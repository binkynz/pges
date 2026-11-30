//! The machine's CPU as the results describe it: the vendor and microarchitecture, never the model name. A
//! cloud provider's custom part numbers name the provider, and the results must not.

/// The CPU's vendor and microarchitecture from `/proc/cpuinfo`, such as `AMD Zen 3`; `None` off Linux.
pub fn class() -> Option<String> {
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").ok()?;
    classify(&cpuinfo)
}

/// The vendor and microarchitecture that `cpuinfo` describes. A part this table does not know is given by
/// its family and model numbers, which name a generation, not a product.
pub fn classify(cpuinfo: &str) -> Option<String> {
    let field = |name: &str| {
        cpuinfo.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            (key.trim() == name).then(|| value.trim().to_owned())
        })
    };

    if let Some(vendor) = field("vendor_id") {
        let family: u32 = field("cpu family")?.parse().ok()?;
        let model: u32 = field("model")?.parse().ok()?;
        return Some(match vendor.as_str() {
            "AuthenticAMD" => amd(family, model),
            "GenuineIntel" => intel(family, model),
            other => format!("{other} family {family} model {model}"),
        });
    }

    let implementer = parse_hex(&field("CPU implementer")?)?;
    let part = parse_hex(&field("CPU part")?)?;
    Some(arm(implementer, part))
}

fn amd(family: u32, model: u32) -> String {
    let class = match (family, model) {
        (0x17, 0x00..=0x2f) => "Zen or Zen+",
        (0x17, _) => "Zen 2",
        (0x19, 0x10..=0x1f | 0x60..=0x7f | 0xa0..=0xaf) => "Zen 4",
        (0x19, _) => "Zen 3",
        (0x1a, _) => "Zen 5",
        _ => return format!("AMD family {family:#x} model {model:#x}"),
    };

    format!("AMD {class}")
}

fn intel(family: u32, model: u32) -> String {
    let class = match (family, model) {
        (6, 0x3c | 0x3f | 0x45 | 0x46) => "Haswell",
        (6, 0x3d | 0x47 | 0x4f | 0x56) => "Broadwell",
        (6, 0x4e | 0x5e) => "Skylake",
        (6, 0x55) => "Skylake or Cascade Lake server",
        (6, 0x8e | 0x9e) => "Kaby Lake or Coffee Lake",
        (6, 0x6a | 0x6c) => "Ice Lake server",
        (6, 0x7d | 0x7e) => "Ice Lake",
        (6, 0x8c | 0x8d) => "Tiger Lake",
        (6, 0x97 | 0x9a) => "Alder Lake",
        (6, 0xb7 | 0xba | 0xbf) => "Raptor Lake",
        (6, 0x8f) => "Sapphire Rapids",
        (6, 0xcf) => "Emerald Rapids",
        (6, 0xad | 0xae) => "Granite Rapids",
        (6, 0xaf) => "Sierra Forest",
        _ => return format!("Intel family {family} model {model:#x}"),
    };

    format!("Intel {class}")
}

fn arm(implementer: u32, part: u32) -> String {
    let class = match (implementer, part) {
        (0x41, 0xd0c) => "Arm Neoverse N1",
        (0x41, 0xd40) => "Arm Neoverse V1",
        (0x41, 0xd49) => "Arm Neoverse N2",
        (0x41, 0xd4f) => "Arm Neoverse V2",
        (0x41, 0xd8e) => "Arm Neoverse N3",
        (0x41, 0xd84) => "Arm Neoverse V3",
        _ => return format!("Arm implementer {implementer:#x} part {part:#x}"),
    };

    class.to_owned()
}

fn parse_hex(text: &str) -> Option<u32> {
    u32::from_str_radix(text.trim_start_matches("0x"), 16).ok()
}

#[cfg(test)]
mod tests {
    use super::classify;

    #[test]
    fn x86_parts_are_named_by_microarchitecture() {
        let amd = "vendor_id\t: AuthenticAMD\ncpu family\t: 25\nmodel\t\t: 1\nmodel name\t: AMD EPYC 7R13 Processor\n";
        let intel = "vendor_id\t: GenuineIntel\ncpu family\t: 6\nmodel\t\t: 106\nmodel name\t: Intel(R) Xeon(R) Platinum 8375C\n";

        assert_eq!(classify(amd).as_deref(), Some("AMD Zen 3"));
        assert_eq!(classify(intel).as_deref(), Some("Intel Ice Lake server"));
    }

    #[test]
    fn arm_parts_are_named_by_core() {
        let neoverse = "processor\t: 0\nCPU implementer\t: 0x41\nCPU part\t: 0xd0c\n";

        assert_eq!(classify(neoverse).as_deref(), Some("Arm Neoverse N1"));
    }

    #[test]
    fn an_unknown_part_gives_numbers_not_a_name() {
        let unknown = "vendor_id\t: GenuineIntel\ncpu family\t: 6\nmodel\t\t: 250\nmodel name\t: Custom Part 1234C\n";

        let class = classify(unknown).unwrap();
        assert_eq!(class, "Intel family 6 model 0xfa");
        assert!(!class.contains("1234C"));
    }
}
