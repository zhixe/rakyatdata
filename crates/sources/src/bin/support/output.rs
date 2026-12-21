use std::{
    fs::{self, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
    process,
    time::{SystemTime, UNIX_EPOCH},
};

struct StagedFile(PathBuf);

impl Drop for StagedFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

pub(super) fn write_new_output(path: &Path, bytes: &[u8]) -> Result<(), &'static str> {
    let directory = path.parent().ok_or("invalid output path")?;
    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| "could not name temporary output")?
        .as_nanos();
    let staging = directory.join(format!(".rakyatdata-prep-{}-{unique}.tmp", process::id()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(&staging)
        .map_err(|_| "could not create temporary output")?;
    let staged = StagedFile(staging);
    let written = file.write_all(bytes).and_then(|()| file.sync_all());
    drop(file);
    written.map_err(|_| "could not finish temporary output")?;
    fs::hard_link(&staged.0, path).map_err(|error| match error.kind() {
        io::ErrorKind::AlreadyExists => "output already exists",
        _ => "could not create new output file",
    })
}
