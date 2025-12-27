use anyhow::{Context, Result, anyhow};
use clap::{Parser};
use crossbeam_channel::{bounded, SendTimeoutError};
use crossterm::{
    cursor,
    terminal::{Clear, ClearType},
    ExecutableCommand,
};
use rusqlite::{params, Connection};
use sha1::{Digest, Sha1};
use std::fs::{self, File};
use std::io::{self, Write, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};
use walkdir::WalkDir;

// Added for special file type filtering on Unix systems
#[cfg(unix)]
use std::os::unix::fs::FileTypeExt;

// --- CLI Argument Parsing ---
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Top directory to walk
    #[arg(index = 1)]
    top_dir: PathBuf,

    /// worker thread count for sha1 computers
    #[arg(short = 'w', long)]
    workers: Option<usize>,
    
    /// Ticker update interval in milliseconds
    #[arg(short = 'i', long, default_value_t = 100)]
    interval: u64,

    #[arg(short = 'v', long, default_value_t = 0)]
    verbosity: u8,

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
    modified: String,
    sha1: String,
    sha1_time_ns: u64, // CHANGED: Field name and unit to nanoseconds
}

#[derive(Clone)]
struct Stats {
    files_processed: Arc<AtomicU64>,
    bytes_processed: Arc<AtomicU64>,
}

impl Stats {
    fn new() -> Self {
        Self {
            files_processed: Arc::new(AtomicU64::new(0)),
            bytes_processed: Arc::new(AtomicU64::new(0)),
        }
    }

    fn record_file(&self, bytes: u64) {
        self.files_processed.fetch_add(1, Ordering::Relaxed);
        self.bytes_processed.fetch_add(bytes, Ordering::Relaxed);
    }

    fn get_snapshot(&self) -> (u64, u64) {
        (
            self.files_processed.load(Ordering::Relaxed),
            self.bytes_processed.load(Ordering::Relaxed),
        )
    }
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
            &entry.sha1_time_ns.to_string() // CHANGED: Output nanoseconds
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
        
        // Performance optimizations
        conn.query_row("PRAGMA journal_mode = WAL;", [], |_| Ok(())).context("Failed to set WAL")?;
        conn.execute("PRAGMA synchronous = NORMAL;", []).context("Failed to set synchronous")?;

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

        // CHANGED: Table column name to sha1_time_ns
        conn.execute(
            "CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY,
                run_id INTEGER,
                path TEXT NOT NULL,
                size_bytes INTEGER,
                modified_time TEXT,
                sha1 TEXT,
                sha1_time_ns INTEGER, 
                FOREIGN KEY(run_id) REFERENCES run_meta(id)
            )",
            [],
        ).context("Failed to create files table")?;

        let start_time = chrono::Utc::now().to_rfc3339();
        conn.execute(
            "INSERT INTO run_meta (top_dir, start_time, interrupted) VALUES (?1, ?2, ?3)",
            params![top_dir.to_string_lossy(), start_time, false],
        ).context("Failed to insert initial run_meta")?;
        
        let run_id = conn.last_insert_rowid();
        conn.execute("BEGIN TRANSACTION", [])?;

        Ok(Self { conn, run_id, last_commit: Instant::now(), pending_records: 0 })
    }

    fn check_commit(&mut self, force: bool) -> Result<()> {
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
        // CHANGED: Insert sha1_time_ns
        self.conn.execute(
            "INSERT INTO files (run_id, path, size_bytes, modified_time, sha1, sha1_time_ns) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![self.run_id, entry.path, entry.size, entry.modified, entry.sha1, entry.sha1_time_ns],
        )?;
        self.pending_records += 1;
        self.check_commit(false)?;
        Ok(())
    }

    fn finish(&mut self, interrupted: bool) -> Result<()> {
        self.check_commit(true)?; 
        let _ = self.conn.execute("COMMIT", []); 
        let end_time = chrono::Utc::now().to_rfc3339();
        self.conn.execute(
            "UPDATE run_meta SET end_time = ?1, interrupted = ?2 WHERE id = ?3",
            params![end_time, interrupted, self.run_id],
        ).context("Failed to UPDATE run_meta in finish")?;

        let _ = self.conn.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |_| Ok(()));
        Ok(())
    }
}

// --- Helper Functions ---

fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;
    if bytes >= GB { format!("{:.2} GB", bytes as f64 / GB as f64) }
    else if bytes >= MB { format!("{:.2} MB", bytes as f64 / MB as f64) }
    else if bytes >= KB { format!("{:.2} KB", bytes as f64 / KB as f64) }
    else { format!("{} B", bytes) }
}

fn compute_sha1_interruptible(path: &Path, running: &Arc<AtomicBool>, buffer: &mut [u8]) -> Result<(String, u64)> {
    let mut file = File::open(path)?;
    let mut hasher = Sha1::new();
    let mut total_size = 0u64;

    loop {
        if !running.load(Ordering::Relaxed) {
            return Err(anyhow!("Interrupted"));
        }
        let n = file.read(buffer)?;
        if n == 0 { break; }
        hasher.update(&buffer[..n]);
        total_size += n as u64;
    }

    let hash = hasher.finalize();
    Ok((hex::encode(hash), total_size))
}

fn main() -> Result<()> {
    let args = Args::parse();
    if args.csv_path.is_none() && args.db_path.is_none() {
        eprintln!("Error: Provide --csv-path (-c) or --db-path (-d).");
        std::process::exit(1);
    }

    let worker_count = args.workers.unwrap_or_else(|| (num_cpus::get() / 2).max(1));
    let global_start = Instant::now();
    
    // Flag for Ctrl-C interrupts
    let running = Arc::new(AtomicBool::new(true));
    // Flag for natural completion
    let done = Arc::new(AtomicBool::new(false));
    
    let stats = Stats::new();

    let r = running.clone();
    ctrlc::set_handler(move || {
        r.store(false, Ordering::SeqCst);
    }).expect("Error setting Ctrl-C handler");

    let (path_tx, path_rx) = bounded::<PathBuf>(1024);
    let (rec_tx, rec_rx) = bounded::<Option<FileRecord>>(1024);

    // 1. Recorder Thread
    let rec_handle = thread::spawn({
        let db_path = args.db_path.clone();
        let csv_path = args.csv_path.clone();
        let top_dir = args.top_dir.clone();
        let running_flag = running.clone();
        
        move || -> Result<()> {
            let mut recorder: Box<dyn Recorder> = if let Some(p) = csv_path {
                Box::new(CsvRecorder::new(&p, &top_dir)?)
            } else {
                Box::new(SqliteRecorder::new(db_path.as_ref().unwrap(), &top_dir)?)
            };

            loop {
                match rec_rx.recv() {
                    Ok(Some(record)) => {
                        if let Err(e) = recorder.record(record) {
                            eprintln!("Recorder error: {}", e);
                        }
                    }
                    Ok(None) | Err(_) => break,
                }
            }

            let interrupted = !running_flag.load(Ordering::SeqCst);
            recorder.finish(interrupted).context("Failed during recorder finish")?;
            Ok(())
        }
    });

    // 2. Ticker Thread
    let ticker_handle = thread::spawn({
        let is_tty = atty::is(atty::Stream::Stdout);
        let running_flag = running.clone();
        let done_flag = done.clone();
        let stats = stats.clone();
        let interval = args.interval;
        
        move || {
            let mut last_tick_time = Instant::now();
            let mut last_bytes = 0u64;
            let mut stdout = io::stdout();

            while running_flag.load(Ordering::Relaxed) && !done_flag.load(Ordering::Relaxed) {
                let (total_files, total_bytes) = stats.get_snapshot();
                
                let now = Instant::now();
                let tick_duration = now.duration_since(last_tick_time).as_secs_f64();
                last_tick_time = now;

                let elapsed = global_start.elapsed().as_secs_f64();
                let avg_rate = if elapsed > 0.1 { total_bytes as f64 / elapsed } else { 0.0 };
                
                let sample_bytes = total_bytes.saturating_sub(last_bytes);
                let inst_rate = if tick_duration > 0.0 { sample_bytes as f64 / tick_duration } else { 0.0 };
                last_bytes = total_bytes;

                let msg = format!(
                    "Time: {:.1}s | Files: {} | Size: {} | Avg: {}/s | Inst: {}/s",
                    elapsed,
                    total_files,
                    format_bytes(total_bytes),
                    format_bytes(avg_rate as u64),
                    format_bytes(inst_rate as u64)
                );

                if is_tty {
                    let _ = stdout.execute(Clear(ClearType::CurrentLine));
                    let _ = stdout.execute(cursor::MoveToColumn(0));
                    let _ = write!(stdout, "{}", msg);
                    let _ = stdout.flush();
                } else {
                    println!("{}", msg);
                }

                let sleep_ms = interval;
                let check_interval = 50;
                let mut slept = 0;
                while slept < sleep_ms 
                      && running_flag.load(Ordering::Relaxed) 
                      && !done_flag.load(Ordering::Relaxed) 
                {
                    let sleep_chunk = check_interval.min(sleep_ms - slept);
                    thread::sleep(Duration::from_millis(sleep_chunk));
                    slept += sleep_chunk;
                }
            }
        }
    });

    // 3. Worker Threads
    let mut worker_handles = Vec::new();
    for _ in 0..worker_count {
        let p_rx = path_rx.clone();
        let r_tx = rec_tx.clone();
        let stats = stats.clone();
        let running_flag = running.clone();

        worker_handles.push(thread::spawn(move || {
            // Allocation happens ONCE per thread on the heap
            let mut reusable_buffer = vec![0u8; 256 * 1024];

            for path in p_rx {
                if !running_flag.load(Ordering::Relaxed) { break; }

                // Metadata safety check added
                let metadata = match fs::metadata(&path) {
                    Ok(m) => m,
                    Err(_) => continue,
                };

                // Filter out non-regular files (pipes, devices, etc.) to prevent hanging
                #[cfg(unix)]
                {
                    let ft = metadata.file_type();
                    if ft.is_char_device() || ft.is_block_device() || ft.is_fifo() || ft.is_socket() {
                        continue; 
                    }
                }
                if !metadata.is_file() { continue; }

                let modified_time = metadata.modified()
                    .map(|t| { let dt: chrono::DateTime<chrono::Utc> = t.into(); dt.to_rfc3339() })
                    .unwrap_or_else(|_| "Unknown".to_string());

                // NEW: Start timer for SHA1 calculation
                let start_time = Instant::now();
                match compute_sha1_interruptible(&path, &running_flag, &mut reusable_buffer) {
                    Ok((sha1, size)) => {
                        // CHANGED: Calculate elapsed nanoseconds
                        let sha1_time_ns = start_time.elapsed().as_nanos() as u64;

                        stats.record_file(size);
                        let record = FileRecord {
                            path: path.to_string_lossy().to_string(),
                            size,
                            modified: modified_time,
                            sha1,
                            sha1_time_ns, // CHANGED: Added nanoseconds to record
                        };

                        loop {
                            match r_tx.send_timeout(Some(record.clone()), Duration::from_millis(200)) {
                                Ok(_) => break,
                                Err(SendTimeoutError::Timeout(_)) => {
                                    if !running_flag.load(Ordering::Relaxed) { return; }
                                }
                                Err(SendTimeoutError::Disconnected(_)) => return,
                            }
                        }
                    }
                    Err(_) => {
                        if !running_flag.load(Ordering::Relaxed) { break; }
                    }
                }
            }
        }));
    }

    // 4. Main Thread: Walk Directory
    // Updated filter to skip virtual filesystems and only send regular files
    for entry in WalkDir::new(&args.top_dir)
        .into_iter()
        .filter_entry(|e| {
            let path = e.path();
            !(path.starts_with("/proc") || path.starts_with("/sys") || path.starts_with("/dev"))
        }) 
    {
        if !running.load(Ordering::SeqCst) { break; }

        if let Ok(e) = entry {
            let ft = e.file_type();
            // Strictly hash regular files only, skip symlinks
            if ft.is_file() && !ft.is_symlink() {
                let path = e.path().to_path_buf();
                
                loop {
                    if !running.load(Ordering::SeqCst) { break; }
                    
                    match path_tx.send_timeout(path.clone(), Duration::from_millis(100)) {
                        Ok(_) => break, 
                        Err(SendTimeoutError::Timeout(_)) => continue,
                        Err(SendTimeoutError::Disconnected(_)) => break,
                    }
                }
            }
        }
    }

    if args.verbosity > 0 { println!("\nDone walking tree"); }

    // --- Shutdown Sequence ---
    drop(path_tx); 
    
    if args.verbosity > 0 { println!("Joining workers..."); }
    for h in worker_handles { let _ = h.join(); }

    done.store(true, Ordering::SeqCst);
    
    let _ = rec_tx.send(None);
    drop(rec_tx); 
    
    let _ = ticker_handle.join();
    if atty::is(atty::Stream::Stdout) { println!(); }
    
    if args.verbosity > 0 { println!("Finalizing DB..."); }
    match rec_handle.join() {
        Ok(result) => { 
            if let Err(e) = result { 
                eprintln!("Recorder Thread Failed: {:#}", e); 
            } 
        }
        Err(e) => { 
            eprintln!("Recorder Thread Panicked: {:?}", e); 
        }
    }

    // NEW: Final Stats Output
    let (final_files, final_bytes) = stats.get_snapshot();
    let total_duration = global_start.elapsed();
    
    println!("\n-------------------------------------------");
    println!("Execution Summary");
    println!("-------------------------------------------");
    println!("Total Time:   {:.2?}", total_duration);
    println!("Total Files:  {}", final_files);
    println!("Total Size:   {}", format_bytes(final_bytes));
    println!("-------------------------------------------");

    Ok(())
}
