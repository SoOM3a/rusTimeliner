// egui 0.38 deprecates `Id::new`; its replacement (`IdSalt`) is not needed for the fixed ids used here.
#![allow(deprecated)]

pub mod app;
pub mod engine;
pub mod tab;
pub mod worker;
