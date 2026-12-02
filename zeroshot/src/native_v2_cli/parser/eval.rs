use std::path::PathBuf;

#[derive(Debug, clap::Subcommand)]
pub(super) enum EvalCommand {
    /// List stored eval summaries in slug order as JSON.
    List,
    /// Show one eval document as JSON.
    Show(EvalSlugArgs),
    /// Store a self-contained eval JSON document.
    Create(EvalCreateArgs),
    /// Remove a stored eval and the run bundles published for it.
    ///
    /// The sample branches the runs delivered to live on the target, not in the bundle, so they
    /// survive this command.
    Clean(EvalSlugArgs),
    /// Run one stored eval's samples on its target and judge the delivered changes.
    ///
    /// Every sample is delivered onto a branch of its own, named
    /// `eval/<slug>/<arm>/<sample>-<stamp>` and created by the target at the arm's pinned revision
    /// when it accepts the sample. A sample therefore never integrates another sample's commits, and a
    /// stamp that stops halfway leaves each run it did measure on its own branch. Those branches
    /// outlive the stamp's bundle too, because the target's reviews reference them: delete a
    /// stamp's branches with `git push origin --delete` once its reviews are no longer needed.
    Run(EvalRunArgs),
}

#[derive(Debug, clap::Args)]
pub(super) struct EvalSlugArgs {
    /// Eval slug, matching its file name without the .json suffix.
    #[arg(value_name = "SLUG")]
    pub(super) slug: String,
}

#[derive(Debug, clap::Args)]
pub(super) struct EvalCreateArgs {
    /// Self-contained eval JSON document.
    #[arg(value_name = "FILE")]
    pub(super) file: PathBuf,
    /// Replace an existing eval instead of refusing the write.
    #[arg(long)]
    pub(super) overwrite: bool,
}

#[derive(Debug, clap::Args)]
pub(super) struct EvalRunArgs {
    /// Stored eval to run.
    #[arg(value_name = "SLUG")]
    pub(super) slug: String,
    /// Named target that receives the sample runs; overrides the eval's own target.
    #[arg(long, value_name = "NAME")]
    pub(super) target: Option<String>,
    /// Start a new stamp instead of continuing the newest incomplete stamp.
    #[arg(long, conflicts_with = "stamp")]
    pub(super) restart: bool,
    /// Continue the stamp with this name instead of the newest incomplete stamp.
    #[arg(long, value_name = "NAME", conflicts_with = "restart")]
    pub(super) stamp: Option<String>,
    /// Re-run the failed stages of the resumed stamp.
    #[arg(long)]
    pub(super) retry_failed: bool,
}
