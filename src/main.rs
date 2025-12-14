use anyhow::{Context, Result};
use clap::{Parser};
use crossbeam_channel::{bounded, TryRecvError};
use crossterm::{
    cursor,
    terminal::{Clear, ClearType},
    ExecutableCommand,
};
use rusqlite::{params, Connection};
use sha1::{Digest, Sha1};
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use walkdir::WalkDir;

// --- CLI Argument Parsing ---

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Top directory to walk
    #[arg(index = 1)]
    top_dir: PathBuf,

    /// Number of worker threads (defaults to half logical CPUs)
    #[arg(short = 'w', long)]
    workers: Option<usize>,

    /// Verbosity level (0=default, 1=errors, 2=info, 3=debug)
    #[arg(short = 'v', long, default_value_t = 0)]
    verbosity: u8,

    // Output options: exclusive group
    #[arg(short = 'c', long, group = "output")]
    csv_path: Option<PathBuf>,

    #[arg(short = 'd', long, group = "output")]
    db_path: Option<PathBuf>,
}

// --- Data Structures ---

#[derive(Debug, Clone)]
struct FileRecord {
    path: String,
    size: u64,
    modified: String, // ISO 8601
    sha1: String,
}

enum StatUpdate {
    FileProcessed(u64), // bytes processed
}

// --- Recorder Trait & Implementations ---

trait Recorder: Send {
    fn record(&mut self, entry: FileRecord) -> Result<()>;
    fn finish(&mut self, interrupted: bool) -> Result<()>;
}

struct CsvRecorder {
    writer: csv::Writer<File>,
}

impl CsvRecorder {
    fn new(path: &Path, top_dir: &Path) -> Result<Self> {
        let mut file = File::create(path).context("Failed to create CSV file")?;
        writeln!(file, "# Top dir: {}", top_dir.display())?;
        
        let writer = csv::Writer::from_writer(file);
        Ok(Self { writer })
    }
}

impl Recorder for CsvRecorder {
    fn record(&mut self, entry: FileRecord) -> Result<()> {
        self.writer.write_record(&[
            &entry.path,
            &entry.size.to_string(),
            &entry.modified,
            &entry.sha1,
        ])?;
        Ok(())
    }

    fn finish(&mut self, _interrupted: bool) -> Result<()> {
        self.writer.flush()?;
        Ok(())
    }
}

struct SqliteRecorder {
    conn: Connection,
    run_id: i64,
    last_commit: Instant,
    pending_records: usize,
}

impl SqliteRecorder {
    fn new(path: &Path, top_dir: &Path) -> Result<Self> {
        let mut conn = Connection::open(path).context("Failed to open SQLite DB")?;
        
        // --- FIX APPLIED HERE: Using query_row for PRAGMAs that return results ---
        // WAL mode improves concurrency, but requires a checkpoint to move data to the .db file
        conn.query_row(
            "PRAGMA journal_mode = WAL;", 
            [], 
            |_| Ok(()),
        ).context("Failed to set PRAGMA journal_mode")?;
        
    // synchronous: Use execute because it is a statement with side effects that returns NO result row.
        conn.execute("PRAGMA synchronous = NORMAL;", [])
            .context("Failed to set PRAGMA synchronous")?;  // -----------------------------------------------------------------------

        // Create tables immediately (Auto-commit)
        conn.execute(
            "CREATE TABLE IF NOT EXISTS run_meta (
                id INTEGER PRIMARY KEY,
                top_dir TEXT NOT NULL,
                start_time TEXT NOT NULL,
                end_time TEXT,
                interrupted BOOLEAN
            )",
            [],
        ).context("Failed to create run_meta table")?;

        conn.execute(
            "CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY,
                run_id INTEGER,
                path TEXT NOT NULL,
                size_bytes INTEGER,
                modified_time TEXT,
                sha1 TEXT,
                FOREIGN KEY(run_id) REFERENCES run_meta(id)
            )",
            [],
        ).context("Failed to create files table")?;

        // Insert run start meta (Auto-commit)
        let start_time = chrono::Utc::now().to_rfc3339();
        conn.execute(
            "INSERT INTO run_meta (top_dir, start_time, interrupted) VALUES (?1, ?2, ?3)",
            params![top_dir.to_string_lossy(), start_time, false],
        ).context("Failed to insert initial run_meta")?;
        
        let run_id = conn.last_insert_rowid();

        // Begin the bulk insert transaction
        conn.execute("BEGIN TRANSACTION", [])?;

        Ok(Self {
            conn,
            run_id,
            last_commit: Instant::now(),
            pending_records: 0,
        })
    }

    fn check_commit(&mut self, force: bool) -> Result<()> {
        // Commit if we have pending records AND (enough time passed OR forced)
        if self.pending_records > 0 && (force || self.last_commit.elapsed() >= Duration::from_secs(1)) {
            self.conn.execute("COMMIT", [])?;
            self.conn.execute("BEGIN TRANSACTION", [])?;
            self.last_commit = Instant::now();
            self.pending_records = 0;
        }
        Ok(())
    }
}

impl Recorder for SqliteRecorder {
    fn record(&mut self, entry: FileRecord) -> Result<()> {
        self.conn.execute(
            "INSERT INTO files (run_id, path, size_bytes, modified_time, sha1) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![self.run_id, entry.path, entry.size, entry.modified, entry.sha1],
        )?;
        self.pending_records += 1;
        self.check_commit(false)?;
        Ok(())
    }

    fn finish(&mut self, interrupted: bool) -> Result<()> {
        // 1. Flush any pending file records
        self.check_commit(true)?; 
        
        // 2. Commit the currently open transaction
        // NOTE: We rely on the fix in 'new' to prevent an error on empty commits.
        self.conn.execute("COMMIT", []).context("Failed to COMMIT transaction in finish")?;

        // 3. Update meta (Auto-commit mode now)
        let end_time = chrono::Utc::now().to_rfc3339();
        self.conn.execute(
            "UPDATE run_meta SET end_time = ?1, interrupted = ?2 WHERE id = ?3",
            params![end_time, interrupted, self.run_id],
        ).context("Failed to UPDATE run_meta in finish")?;

        // 4. Force Checkpoint: Must use query_row because the PRAGMA returns a result row.
        self.conn.query_row(
            "PRAGMA wal_checkpoint(TRUNCATE);",
            [],
            |_| Ok(()), // Closure consumes the single result row
        ).context("Failed to execute WAL checkpoint PRAGMA")?;

        Ok(())
    }
}

// --- Helper Functions ---

fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;

    if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}

fn compute_sha1(path: &Path) -> Result<(String, u64)> {
    let mut file = File::open(path)?;
    let mut hasher = Sha1::new();
    let size = io::copy(&mut file, &mut hasher)?;
    let hash = hasher.finalize();
    Ok((hex::encode(hash), size))
}

// --- Main ---

fn main() -> Result<()> {
    let args = Args::parse();
    
    if args.csv_path.is_none() && args.db_path.is_none() {
        eprintln!("Error: You must provide either --csv-path (-c) or --db-path (-d).");
        std::process::exit(1);
    }

    let worker_count = args.workers.unwrap_or_else(|| {
        let cpus = num_cpus::get();
        if cpus > 1 { cpus / 2 } else { 1 }
    });

    let global_start = Instant::now();

    // Signal handler
    let running = Arc::new(AtomicBool::new(true));
    let r = running.clone();
    ctrlc::set_handler(move || {
        // Only print newline if we are in a terminal to clear the status line
        if atty::is(atty::Stream::Stdout) {
            println!("\nStopping...");
        }
        r.store(false, Ordering::SeqCst);
    }).expect("Error setting Ctrl-C handler");

    // Channels
    let (path_tx, path_rx) = bounded::<PathBuf>(1024);
    let (rec_tx, rec_rx) = bounded::<Option<FileRecord>>(1024);
    let (stat_tx, stat_rx) = bounded::<StatUpdate>(1024);

    // 1. Spawn Recorder Thread
    let rec_handle = thread::spawn({
        let db_path = args.db_path.clone();
        let csv_path = args.csv_path.clone();
        let top_dir = args.top_dir.clone();
        let running_flag = running.clone();
        
        move || -> Result<()> {
            let mut recorder: Box<dyn Recorder> = if let Some(p) = csv_path {
                Box::new(CsvRecorder::new(&p, &top_dir)?)
            } else {
                // We know db_path is Some because of main check
                Box::new(SqliteRecorder::new(db_path.as_ref().unwrap(), &top_dir)?)
            };

            while let Ok(msg) = rec_rx.recv() {
                match msg {
                    Some(record) => {
                         if let Err(e) = recorder.record(record) {
                            eprintln!("Recorder error: {}", e);
                         }
                    }
                    None => break, // End of stream
                }
            }

            let interrupted = !running_flag.load(Ordering::SeqCst);
            recorder.finish(interrupted).context("Failed during recorder finish")?;
            Ok(())
        }
    });

    // 2. Spawn Ticker Thread
    let ticker_handle = thread::spawn({
        let is_tty = atty::is(atty::Stream::Stdout);
        
        move || {
            let mut total_files = 0u64;
            let mut total_bytes = 0u64;
            let mut stdout = io::stdout();

            loop {
                // Drain stats channel
                let mut had_update = false;
                loop {
                    match stat_rx.try_recv() {
                        Ok(StatUpdate::FileProcessed(b)) => {
                            total_files += 1;
                            total_bytes += b;
                            had_update = true;
                        },
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => return,
                    }
                }

                let elapsed = global_start.elapsed().as_secs_f64();
                let rate = if elapsed > 0.0 { total_bytes as f64 / elapsed } else { 0.0 };

                let msg = format!(
                    "Time: {:.1}s | Files: {} | Size: {} | Rate: {}/s",
                    elapsed,
                    total_files,
                    format_bytes(total_bytes),
                    format_bytes(rate as u64)
                );

                if is_tty {
                    let _ = stdout.execute(Clear(ClearType::CurrentLine));
                    let _ = stdout.execute(cursor::MoveToColumn(0));
                    write!(stdout, "{}", msg).unwrap();
                    let _ = stdout.flush();
                } else if had_update {
                    println!("{}", msg);
                }

                thread::sleep(Duration::from_millis(100));
            }
        }
    });

    // 3. Spawn Worker Threads
    let mut worker_handles = Vec::new();
    for _ in 0..worker_count {
        let p_rx = path_rx.clone();
        let r_tx = rec_tx.clone();
        let s_tx = stat_tx.clone();
        let verbosity = args.verbosity;

        worker_handles.push(thread::spawn(move || {
            for path in p_rx {
                let modified_time = match fs::metadata(&path).and_then(|m| m.modified()) {
                    Ok(t) => {
                        let dt: chrono::DateTime<chrono::Utc> = t.into();
                        dt.to_rfc3339()
                    },
                    Err(_) => "Unknown".to_string(),
                };

                match compute_sha1(&path) {
                    Ok((sha1, size)) => {
                        let record = FileRecord {
                            path: path.to_string_lossy().to_string(),
                            size,
                            modified: modified_time,
                            sha1,
                        };
                        
                        let _ = s_tx.send(StatUpdate::FileProcessed(size));
                        let _ = r_tx.send(Some(record));
                    }
                    Err(e) => {
                        if verbosity >= 1 {
                            eprintln!("Error scanning {}: {}", path.display(), e);
                        }
                    }
                }
            }
        }));
    }

    // 4. Main Thread: Walk Directory
    drop(path_rx); 
    
    for entry in WalkDir::new(&args.top_dir) {
        if !running.load(Ordering::SeqCst) {
            break; 
        }

        match entry {
            Ok(e) => {
                if e.file_type().is_file() {
                    if path_tx.send(e.path().to_path_buf()).is_err() {
                        break; 
                    }
                }
            }
            Err(e) => {
                if args.verbosity >= 1 {
                    eprintln!("Error walking directory: {}", e);
                }
            }
        }
    }

    // Shutdown Sequence
    drop(path_tx); // Signals workers to stop
    for h in worker_handles {
        let _ = h.join();
    }

    drop(rec_tx); // Signals recorder to stop
    drop(stat_tx); // Signals ticker to stop

    let _ = ticker_handle.join();
    
    // Clean up CLI cursor
    if atty::is(atty::Stream::Stdout) {
        println!();
    }

    // Join recorder and CHECK FOR ERRORS
    match rec_handle.join() {
        Ok(result) => {
            if let Err(e) = result {
                eprintln!("\nRecorder Thread Failed: {:#}", e);
                std::process::exit(1);
            }
        }
        Err(e) => {
            eprintln!("\nRecorder Thread Panicked: {:?}", e);
            std::process::exit(1);
        }
    }

    Ok(())
}
