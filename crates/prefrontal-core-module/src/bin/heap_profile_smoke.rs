//! Release-mode symbolization proof, using the wire operation's dump writer.

use prefrontal_core_module::heap_profile;

#[inline(never)]
fn allocate_known_heap_profile_structure() -> Vec<Box<[u8; 256]>> {
    (0..262_144)
        .map(|index| Box::new([std::hint::black_box(index as u8); 256]))
        .collect()
}

fn main() {
    let data_dir = std::env::args_os()
        .nth(1)
        .expect("supply a scratch data directory");
    let structure = allocate_known_heap_profile_structure();
    let profile = heap_profile::dump(std::path::Path::new(&data_dir)).expect("write heap profile");
    println!("{}", serde_json::to_string(&profile).unwrap());
    std::hint::black_box(structure);
}
