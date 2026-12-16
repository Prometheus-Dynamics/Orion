//! The groups whose programs are apps (`socket.app_groups`).

use std::path::Path;

use orion_config::Security;

use crate::CommSettings;

/// The ids of the groups in `socket.app_groups`, by number or by name in `group`. None with
/// security off: every program on the board is then as good as any other. A group that is not
/// one here is said as an error: its programs, if it has any, are trusted as the rest of the
/// board is.
pub(crate) fn gids(settings: &CommSettings, group: &Path) -> Vec<u32> {
    if settings.config.security == Security::Off || settings.app_groups.is_empty() {
        return Vec::new();
    }
    let text = std::fs::read_to_string(group).unwrap_or_default();
    let found = settings.app_groups.iter().filter_map(|name| {
        let gid = name.parse().ok().or_else(|| {
            text.lines().find_map(|line| {
                let mut parts = line.split(':');
                (parts.next()? == name).then_some(())?;
                parts.nth(1)?.parse().ok()
            })
        });
        if gid.is_none() {
            tracing::error!(
                "socket.app_groups: {name} is not a group here: its programs are not kept to \
                 what apps may do"
            );
        }
        gid
    });
    found.collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use orion_config::Source;

    fn settings(security: Security, groups: &str) -> CommSettings {
        let text = format!("socket.app_groups = {groups}\n");
        let mut source = Source::parse(&text, Vec::new()).expect("source");
        let mut settings = CommSettings::from_source(&mut source).expect("settings");
        settings.config.security = security;
        settings
    }

    #[test]
    fn a_group_is_found_by_name_or_number_and_none_counts_with_security_off() {
        let dir = orion_scratch::Scratch::new("comm-apps");
        let group = dir.join("group");
        let groups = "root:x:0:\norion:x:993:a,b\naddons:x:990:\nodd:x:many:\n";
        std::fs::write(&group, groups).expect("write");
        let named = "addons, nobodys, odd, 991";
        assert_eq!(gids(&settings(Security::On, named), &group), [990, 991]);
        assert!(gids(&settings(Security::Off, named), &group).is_empty());
        assert!(gids(&settings(Security::On, ""), &group).is_empty());
        // With no list of groups to look in, a number is still one.
        let none = dir.join("none");
        assert_eq!(gids(&settings(Security::On, named), &none), [991]);
    }
}
