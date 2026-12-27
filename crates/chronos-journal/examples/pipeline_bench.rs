//! Sustained synthetic bursts through the codec, SPSC, price ladder and journal.

#[cfg(target_os = "linux")]
#[path = "pipeline/run.rs"]
mod run;

#[cfg(target_os = "linux")]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    run::main()
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("The pipeline benchmark requires Linux.");
    std::process::exit(1);
}
