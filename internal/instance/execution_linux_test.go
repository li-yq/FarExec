package instance

const exampleIsolation = `command = [
    "bwrap", "--unshare-all", "--die-with-parent", "--new-session",
    "--ro-bind", "/data/rootfs", "/",
    "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp",
    "--clearenv", "--setenv", "HOME", "/workspace",
    "--setenv", "PATH", "/usr/bin:/bin",
]`
