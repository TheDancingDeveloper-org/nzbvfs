//! `nzbvfs-probe`: `nzbvfs probe` under its own name, taking the flags
//! nzbvault's verify-bridge passes its `--plan-probe-bin` (WI-5513, ED-2):
//! `nzbvfs-probe --providers <file> --nzb <path> --timeout <dur>`.

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    std::process::exit(nzbvfs::probe::run_cli(&args));
}
