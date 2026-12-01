//! Keep term analysis identical on trie-owned and Tantivy-owned object fields.
use tantivy::tokenizer::{
    BoxTokenStream, RemoveLongFilter, SimpleTokenizer, TextAnalyzer, Token, TokenStream, Tokenizer,
};

pub(super) const NAME: &str = "unicode_fold";

pub(super) fn analyzer() -> TextAnalyzer {
    let words = TextAnalyzer::builder(SimpleTokenizer::default())
        .filter(RemoveLongFilter::limit(40))
        .build();
    TextAnalyzer::from(FoldWords(words))
}

#[derive(Clone)]
struct FoldWords(TextAnalyzer);

impl Tokenizer for FoldWords {
    type TokenStream<'a> = FoldStream<'a>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        FoldStream(self.0.token_stream(text))
    }
}

struct FoldStream<'a>(BoxTokenStream<'a>);

impl TokenStream for FoldStream<'_> {
    fn advance(&mut self) -> bool {
        if !self.0.advance() {
            return false;
        }
        let text = &mut self.0.token_mut().text;
        if text.is_ascii() {
            text.make_ascii_lowercase();
        } else {
            *text = pil_codec::text::fold(text).into_owned();
        }
        true
    }

    fn token(&self) -> &Token {
        self.0.token()
    }
    fn token_mut(&mut self) -> &mut Token {
        self.0.token_mut()
    }
}
