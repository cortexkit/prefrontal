    // Folders in prose and wildcards, included into spec.rs.

    /// Emphasis and a question mark belong to the sentence. Every other `*` or `?`
    /// after a path is a wildcard, which a spec must replace with a folder or a file.
    #[test]
    fn a_folder_in_bold_or_before_a_question_mark_is_no_wildcard() {
        use prefrontal_campaign::spec::runtime::spec_fire_citation_refusal as refusal;
        let refused = |line: &str| refusal(format!("## Intent\n\n{line}\n").as_bytes()).is_some();
        for line in [
            "- **src/**: the web client.",
            "- *docs/*: the guides.",
            "* **crates/api/**, the server.",
            "- ***src/***: the web client.",
            "**Change only src/** and nothing else.",
            "Edit (**docs/**).",
            "Which of these files belong in docs/?",
            "**What goes into docs/?**",
            "Is it in crates/api?",
            "- **`src/`**: the web client.",
        ] {
            assert!(!refused(line), "{line}");
        }
        for line in [
            "Fence src/** and nothing else.",
            "Fence `src/**` and `docs/*`.",
            "**Note:** fence docs/**.",
            "Fence crates/a/**, crates/b/** and docs/**.",
            "* src/* holds the client.",
            "**Only `src/**`** changes.",
            "The file `docs/?` is one letter long.",
            "**src/**/client changes.",
        ] {
            assert!(refused(line), "{line}");
        }
    }
