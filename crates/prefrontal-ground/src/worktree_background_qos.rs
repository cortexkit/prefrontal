#[cfg(target_os = "macos")]
pub(super) mod darwin {
    // Darwin's C enum can include private classes not represented by libc's Rust enum.
    pub type Class = libc::c_uint;
    pub const UNSPECIFIED: Class = 0;
    pub const BACKGROUND: Class = 0x09;
    #[cfg(test)]
    pub const UTILITY: Class = 0x11;

    unsafe extern "C" {
        pub fn pthread_get_qos_class_np(
            thread: libc::pthread_t,
            class: *mut Class,
            relative_priority: *mut libc::c_int,
        ) -> libc::c_int;
        pub fn pthread_set_qos_class_self_np(
            class: Class,
            relative_priority: libc::c_int,
        ) -> libc::c_int;
        #[cfg(test)]
        pub fn qos_class_self() -> Class;
    }
}

/// Lower removal priority without leaving a pooled blocking thread at background QoS.
pub(in super::super) struct BackgroundQos {
    #[cfg(target_os = "macos")]
    previous: Option<(darwin::Class, libc::c_int)>,
    _thread_bound: std::marker::PhantomData<std::rc::Rc<()>>,
}

impl BackgroundQos {
    pub(in super::super) fn enter() -> Self {
        Self {
            #[cfg(target_os = "macos")]
            previous: {
                // SAFETY: this reads the current thread and writes to local out parameters.
                let mut class = darwin::UNSPECIFIED;
                let mut priority = 0;
                let status = unsafe {
                    darwin::pthread_get_qos_class_np(
                        libc::pthread_self(),
                        &mut class,
                        &mut priority,
                    )
                };
                // The setter cannot restore an unspecified class. Leave such threads alone.
                if status == 0
                    && class != darwin::UNSPECIFIED
                    && (class != darwin::BACKGROUND || priority != 0)
                    // SAFETY: the setter only changes the calling thread.
                    && unsafe { darwin::pthread_set_qos_class_self_np(darwin::BACKGROUND, 0) }
                        == 0
                {
                    Some((class, priority))
                } else {
                    None
                }
            },
            _thread_bound: std::marker::PhantomData,
        }
    }
}

impl Drop for BackgroundQos {
    fn drop(&mut self) {
        #[cfg(target_os = "macos")]
        if let Some((class, priority)) = self.previous {
            // SAFETY: the guard cannot leave the thread that read this class and priority.
            unsafe { darwin::pthread_set_qos_class_self_np(class, priority) };
        }
    }
}
