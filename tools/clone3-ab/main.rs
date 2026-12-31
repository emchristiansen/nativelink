use nativelink_worker::{action_cgroup, running_actions_manager::ab_trace};
use std::time::Duration;

fn main() {
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() == Some(std::ffi::OsStr::new(action_cgroup::launcher::SUBCOMMAND)) {
        return action_cgroup::launcher::enter(args).unwrap();
    }
    assert_eq!(
        std::env::var("NATIVELINK_TEST_DELEGATED_CGROUP").as_deref(),
        Ok("1")
    );
    let membership = std::fs::read_to_string("/proc/self/cgroup").unwrap();
    assert!(membership.trim().ends_with(".scope"));
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_secs(480));
        std::process::exit(124);
    });
    let dir = tempfile::tempdir().unwrap();
    std::env::set_current_dir(dir.path()).unwrap();
    action_cgroup::setup_delegated_cgroups();
    assert!(action_cgroup::service_cgroup_dir().is_some());
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(256)
        .thread_stack_size(8 * 1024 * 1024)
        .build()
        .unwrap()
        .block_on(ab_trace::run());
}
