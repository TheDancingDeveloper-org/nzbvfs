//! Release languages and the language rule.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Language {
    English,
    French,
    German,
    Spanish,
    Italian,
    Portuguese,
    Russian,
    Japanese,
    Korean,
    Chinese,
    Hindi,
    Dutch,
    Swedish,
    Polish,
    Turkish,
    /// A multi-audio release (MULTi, dual audio). It carries several audio
    /// tracks, so it satisfies any language rule.
    Multi,
}

impl Language {
    pub fn name(self) -> &'static str {
        match self {
            Self::English => "English",
            Self::French => "French",
            Self::German => "German",
            Self::Spanish => "Spanish",
            Self::Italian => "Italian",
            Self::Portuguese => "Portuguese",
            Self::Russian => "Russian",
            Self::Japanese => "Japanese",
            Self::Korean => "Korean",
            Self::Chinese => "Chinese",
            Self::Hindi => "Hindi",
            Self::Dutch => "Dutch",
            Self::Swedish => "Swedish",
            Self::Polish => "Polish",
            Self::Turkish => "Turkish",
            Self::Multi => "Multi",
        }
    }

    /// From an arr language name (`"English"`); case-insensitive.
    pub fn from_name(name: &str) -> Option<Self> {
        const ALL: [Language; 16] = [
            Language::English,
            Language::French,
            Language::German,
            Language::Spanish,
            Language::Italian,
            Language::Portuguese,
            Language::Russian,
            Language::Japanese,
            Language::Korean,
            Language::Chinese,
            Language::Hindi,
            Language::Dutch,
            Language::Swedish,
            Language::Polish,
            Language::Turkish,
            Language::Multi,
        ];
        ALL.into_iter()
            .find(|l| l.name().eq_ignore_ascii_case(name.trim()))
    }
}

/// Which release languages a result may have.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LanguageRule {
    /// Empty means any language.
    pub allowed: Vec<Language>,
    /// Keep a release that names no language. Most English releases do not,
    /// so this is the usual setting when `allowed` is English.
    pub accept_untagged: bool,
}

impl LanguageRule {
    pub fn any() -> Self {
        Self::default()
    }

    pub fn only(allowed: Vec<Language>, accept_untagged: bool) -> Self {
        Self {
            allowed,
            accept_untagged,
        }
    }

    pub fn accepts(&self, found: &[Language]) -> bool {
        if self.allowed.is_empty() {
            return true;
        }
        if found.is_empty() {
            return self.accept_untagged;
        }
        found
            .iter()
            .any(|l| *l == Language::Multi || self.allowed.contains(l))
    }
}
