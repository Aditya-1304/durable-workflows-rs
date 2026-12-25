pub use fail::FailScenario;

macro_rules! crash_point {
    ($name:literal) => {
        fail::fail_point!($name, |_| std::process::abort())
    };
    ($name:literal, $cond:expr) => {
        fail::fail_point!($name, $cond, |_| std::process::abort())
    };
}

pub(crate) use crash_point;
