//! The session helper a test board's shell is started in (`Options::shell`). The `orion`
//! binary is one too: on a board the comm core's own binary is its helper. See
//! `orion_ssh::helper`.

fn main() {
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() != Some(orion_ssh::helper::MODE.as_ref()) {
        eprintln!("orion-stub-shell-helper: started by the shell service, not by hand");
        std::process::exit(2);
    }
    std::process::exit(orion_ssh::helper::main(args));
}
