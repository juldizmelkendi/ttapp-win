fn main() {
    #[cfg(target_os = "windows")]
    {
        if std::path::Path::new("assets/app_icon.ico").exists() {
            let mut res = winres::WindowsResource::new();
            res.set_icon("assets/app_icon.ico");
            res.set("ProductName", "TikTok MP3 Bot");
            res.set("FileDescription", "TikTok MP3 Bot (Native GUI)");
            let _ = res.compile();
        }
    }
}
