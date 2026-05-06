fn main() {
    shadow_rs::ShadowBuilder::builder()
        .build()
        .expect("failed to collect build metadata");
}
