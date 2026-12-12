//! Stands in for `rclone rcd` in tests/output_drain.rs: logs 2 MB to stderr (as rclone does at
//! NOTICE and above), and only then drops a marker file next to the --config path. A daemon whose
//! output nobody reads blocks in the first write and never gets to the marker.
use std::io::Write;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let config = args.iter().position(|a| a == "--config").map(|i| args[i + 1].clone()).unwrap();
    let line = format!("{}\n", "NOTICE: retrying after a transient error ".repeat(2));
    let mut err = std::io::stderr();
    err.write_all(b"NOTICE: not utf-8 \xff\xfe\n").unwrap();
    for _ in 0..25_000 {
        err.write_all(line.as_bytes()).unwrap();
    }
    let marker = std::path::Path::new(&config).with_file_name("fake-rclone-done");
    std::fs::write(marker, b"done").unwrap();
    std::thread::sleep(std::time::Duration::from_secs(30));
}
