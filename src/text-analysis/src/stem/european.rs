// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use crate::is_letter;
use crate::stem::{Rule, Word, back, ends, ends_any, fold, fold_vowel, strip, swap};

pub(crate) fn french(word: &mut Word) {
    if word.len() > 5 && ends(word, "x") {
        if ends(word, "aux") && !ends(word, "eaux") {
            swap(word, 2, "lx");
        }
        word.pop();
    }
    strip(word, &[(3, "x", 1, "")]);
    strip(word, &[(3, "s", 1, "")]);
    french_suffix(word);
    if word.len() > 4 {
        fold(word, |c| match c {
            'à' | 'á' | 'â' => 'a',
            'ô' => 'o',
            'è' | 'é' | 'ê' => 'e',
            'ù' | 'û' => 'u',
            'î' => 'i',
            'ç' => 'c',
            c => c,
        });
        word.dedup_by(|c, last| c == last && is_letter(*c));
    }
    strip(word, &[(4, "ie", 2, "")]);
    if word.len() > 4 {
        for ending in ["r", "e", "e"] {
            strip(word, &[(0, ending, 1, "")]);
        }
        single(word);
    }
}

/// Removes the last letter if it is there twice.
fn single(word: &mut Word) {
    if word.len() > 1 && back(word, 1) == back(word, 2) && is_letter(back(word, 1)) {
        word.pop();
    }
}

fn french_suffix(word: &mut Word) {
    let done = strip(word, &[(9, "issement", 8, "ir"), (8, "issant", 6, "ir")]);
    if done {
        return;
    }
    if strip(word, &[(6, "ement", 4, "")]) {
        strip(word, &[(3, "ive", 3, "if")]);
        return;
    }
    let done = strip(
        word,
        &[
            (11, "ficatrice", 9, "fier"),
            (10, "ficateur", 8, "fier"),
            (9, "catrice", 7, "quer"),
            (8, "cateur", 6, "quer"),
            (8, "atrice", 6, "er"),
            (7, "ateur", 5, "er"),
        ],
    );
    if done {
        return;
    }
    strip(word, &[(6, "trice", 5, "teur")]);
    let done = strip(
        word,
        &[
            (5, "ième", 4, ""),
            (7, "teuse", 5, "ter"),
            (6, "teur", 4, "ter"),
            (5, "euse", 2, ""),
            (8, "ère", 3, "er"),
            (7, "ive", 3, "if"),
            (4, "folle molle", 3, "u"),
            (9, "nnelle", 5, ""),
            (9, "nnel", 3, ""),
        ],
    );
    if done {
        return;
    }
    strip(word, &[(4, "ète", 3, "et")]);
    strip(word, &[(8, "ique", 4, "")]);
    if strip(word, &[(8, "esse", 3, ""), (7, "inage", 3, "")]) {
        return;
    }
    if strip(word, &[(9, "isation", 7, "")]) {
        strip(word, &[(5, "ual", 2, "el")]);
        return;
    }
    strip(word, &[(9, "isateur", 7, ""), (8, "ation ition", 5, "")]);
}

pub(crate) fn french_minimal(word: &mut Word) {
    if word.len() < 6 {
        return;
    }
    if ends(word, "x") {
        let count = if ends(word, "aux") { 2 } else { 1 };
        swap(word, count, ["", "l"][count - 1]);
        return;
    }
    for ending in ["s", "r", "e", "é"] {
        strip(word, &[(0, ending, 1, "")]);
    }
    single(word);
}

/// Whether an s or st after the letter is an ending.
const GERMAN_ENDING: &str = "b d f g h k l m n t";

pub(crate) fn german(word: &mut Word) {
    fold(word, |c| match c {
        'ë' | 'è' | 'é' | 'ê' => c,
        c => fold_vowel(c),
    });
    let rules: &[Rule] = &[
        (5, "ern", 3, ""),
        (4, "em en er es", 2, ""),
        (3, "e", 1, ""),
    ];
    if !strip(word, rules)
        && word.len() > 3
        && ends(word, "s")
        && ends_any(&word[..word.len() - 1], GERMAN_ENDING)
    {
        word.pop();
    }
    if !strip(word, &[(5, "est", 3, ""), (4, "er en", 2, "")])
        && word.len() > 4
        && ends(word, "st")
        && ends_any(&word[..word.len() - 2], GERMAN_ENDING)
    {
        swap(word, 2, "");
    }
}

pub(crate) fn german_minimal(word: &mut Word) {
    if word.len() < 5 {
        return;
    }
    fold(word, |c| match c {
        'ä' => 'a',
        'ö' => 'o',
        'ü' => 'u',
        c => c,
    });
    strip(
        word,
        &[
            (6, "nen", 3, ""),
            (5, "en se es er", 2, ""),
            (0, "n e s r", 1, ""),
        ],
    );
}

/// The stemmer of Caumanns, which was the first in Lucene.
pub(crate) fn german_first(word: &mut Word) {
    const DIGRAPHS: [(&str, char); 6] = [
        ("sch", '$'),
        ("ch", '§'),
        ("ei", '%'),
        ("ie", '&'),
        ("ig", '#'),
        ("st", '!'),
    ];
    *word = word.iter().flat_map(|c| c.to_lowercase()).collect();
    if !word.iter().all(|c| is_letter(*c)) {
        return;
    }
    // Sequences that belong together become one character.
    let mut short: Word = vec![];
    let mut saved = 0;
    let mut rest = std::mem::take(word);
    rest.reverse();
    while let Some(c) = rest.pop() {
        let mut c = match c {
            c if short.last() == Some(&c) => '*',
            'ä' => 'a',
            'ö' => 'o',
            'ü' => 'u',
            'ß' => {
                rest.push('s');
                saved += 1;
                's'
            }
            c => c,
        };
        let digraph = DIGRAPHS.iter().find(|(digraph, _)| {
            let mut chars = digraph.chars();
            chars.next() == Some(c)
                && chars
                    .clone()
                    .eq(rest.iter().rev().take(chars.count()).copied())
        });
        if let Some((digraph, sign)) = digraph {
            rest.truncate(rest.len() - (digraph.len() - 1));
            saved += digraph.len() - 1;
            c = *sign;
        }
        short.push(c);
    }
    german_first_strip(&mut short, saved);
    if short.len() > 5 && ends(&short, "erin*") {
        short.pop();
        german_first_strip(&mut short, saved);
    }
    strip(&mut short, &[(0, "z", 1, "x")]);
    for c in short {
        match DIGRAPHS.iter().find(|(_, sign)| *sign == c) {
            Some((digraph, _)) => word.extend(digraph.chars()),
            None if c == '*' => word.extend(word.last().copied()),
            None => word.push(c),
        }
    }
    if word.len() > 4
        && let Some(at) = word
            .windows(4)
            .position(|part| part == ['g', 'e', 'g', 'e'])
    {
        word.drain(at..at + 2);
    }
}

fn german_first_strip(word: &mut Word, saved: usize) {
    while word.len() > 3 {
        let len = word.len() + saved;
        let two = len > 5 && ends(word, "nd") || len > 4 && ends_any(word, "em er");
        if two {
            swap(word, 2, "");
        } else if !strip(word, &[(0, "e s n t", 1, "")]) {
            break;
        }
    }
}

pub(crate) fn spanish(word: &mut Word) {
    if word.len() < 5 {
        return;
    }
    fold(word, fold_vowel);
    strip(
        word,
        &[
            (0, "o a e", 1, ""),
            (0, "eses", 2, ""),
            (0, "ces", 3, "z"),
            (0, "os as es", 2, ""),
        ],
    );
}

pub(crate) fn italian(word: &mut Word) {
    if word.len() < 6 {
        return;
    }
    fold(word, fold_vowel);
    strip(
        word,
        &[(0, "ie he hi ii ia io", 2, ""), (0, "e i a o", 1, "")],
    );
}

pub(crate) fn portuguese(word: &mut Word) {
    if word.len() < 4 {
        return;
    }
    strip(
        word,
        &[
            (4, "res ses les zes", 2, ""),
            (3, "ns", 2, "m"),
            (4, "eis éis", 3, "el"),
            (4, "ais", 2, "l"),
            (4, "óis", 3, "ol"),
            (4, "is", 1, "l"),
            (3, "ões ães", 3, "ão"),
            (6, "mente", 5, ""),
            (3, "s", 1, ""),
        ],
    );
    strip(
        word,
        &[
            (7, "inha iaca eira", 1, "o"),
            (6, "osa ica ida ada iva ama", 1, "o"),
            (6, "ona", 3, "ão"),
            (6, "ora", 1, ""),
            (6, "esa", 3, "ês"),
            (6, "na", 1, "o"),
        ],
    );
    strip(word, &[(4, "e a o", 1, "")]);
    fold(word, |c| match c {
        'ã' => 'a',
        'õ' => 'o',
        'ç' => 'c',
        c => fold_vowel(c),
    });
}

pub(crate) fn hungarian(word: &mut Word) {
    fold(word, |c| match c {
        'á' => 'a',
        'ë' | 'é' => 'e',
        'í' => 'i',
        'ó' | 'ő' | 'õ' | 'ö' => 'o',
        'ú' | 'ű' | 'ũ' | 'û' | 'ü' => 'u',
        c => c,
    });
    hungarian_case(word);
    hungarian_possessive(word);
    strip(word, &[(4, "ak ok ek", 2, ""), (3, "k", 1, "")]);
    strip(word, &[(3, "a e i o", 1, "")]);
}

fn is_vowel(c: char) -> bool {
    matches!(c, 'a' | 'e' | 'i' | 'o' | 'u' | 'y')
}

fn hungarian_case(word: &mut Word) {
    let rules: &[Rule] = &[
        (6, "kent", 4, ""),
        (
            5,
            "nak nek val vel ert rol ban ben bol nal nel hoz hez tol",
            3,
            "",
        ),
    ];
    if strip(word, rules) {
        return;
    }
    let doubled = |at| !is_vowel(back(word, at)) && back(word, at) == back(word, at + 1);
    if word.len() > 5 && ends_any(word, "al el") && doubled(3) {
        swap(word, 3, "");
        return;
    }
    let rules: &[Rule] = &[(4, "at et ot va ve ra re ba be ul ig", 2, "")];
    if strip(word, rules) || word.len() <= 4 {
        return;
    }
    if ends_any(word, "on en") && !is_vowel(back(word, 3)) {
        swap(word, 2, "");
    } else if ends_any(word, "t n") {
        word.pop();
    } else if ends_any(word, "a e") && !is_vowel(back(word, 2)) && back(word, 2) == back(word, 3) {
        swap(word, 2, "");
    }
}

fn hungarian_possessive(word: &mut Word) {
    let len = word.len();
    let vowel = |at| is_vowel(back(word, at));
    let count = if len > 6 && (!vowel(5) && ends_any(word, "atok otok etek"))
        || len > 6 && ends_any(word, "itek itok")
    {
        4
    } else if len > 5
        && (!vowel(4) && ends_any(word, "unk tok tek")
            || vowel(4) && ends(word, "juk")
            || ends(word, "ink"))
    {
        3
    } else if len > 4
        && (!vowel(3) && ends_any(word, "am em om ad ed od uk")
            || vowel(3) && ends_any(word, "nk ja je")
            || ends_any(word, "im id ik"))
    {
        2
    } else if len > 3
        && (!vowel(2) && ends_any(word, "a e")
            || vowel(2) && ends_any(word, "m d")
            || ends(word, "i"))
    {
        1
    } else {
        0
    };
    swap(word, count, "");
}

pub(crate) fn finnish(word: &mut Word) {
    if word.len() < 4 {
        return;
    }
    fold(word, |c| match c {
        'ä' | 'å' => 'a',
        'ö' => 'o',
        c => c,
    });
    while strip(word, &[(8, "kin", 3, ""), (8, "ko", 2, "")]) {}
    strip(word, &[(11, "dellinen", 8, ""), (11, "dellisuus", 9, "")]);
    strip(
        word,
        &[
            (5, "lla tse sti", 3, ""),
            (5, "ni", 2, ""),
            (5, "aa", 1, ""),
        ],
    );
    finnish_case(word);
    strip(word, &[(5, "hde", 3, "ksi")]);
    strip(word, &[(4, "ei at", 2, ""), (3, "t s j e a i", 1, "")]);
    strip(word, &[(8, "e o u", 1, "")]);
    if strip(word, &[(4, "i", 1, "")]) || word.len() > 4 {
        if word.len() > 4 {
            word.dedup_by(|c, last| c == last && matches!(c, 'k' | 'p' | 't'));
        }
    }
}

fn finnish_case(word: &mut Word) {
    let rules: &[Rule] = &[
        (8, "nnen", 4, "s"),
        (8, "ntena", 5, "s"),
        (8, "tten", 4, ""),
        (8, "eiden", 5, ""),
        (6, "neen niin seen teen inen", 4, ""),
        (6, "han hen hin hon hun hyn", 3, ""),
        (6, "den", 3, "s"),
        (6, "ksen", 4, "s"),
        (6, "ssa sta lla lta tta ksi lle", 3, ""),
        (5, "na ne", 2, ""),
        (5, "nei", 3, ""),
        (4, "ja ta", 2, ""),
        (4, "a", 1, ""),
        (4, "an en in on un yn", 2, ""),
        (4, "n", 1, ""),
    ];
    strip(word, rules);
}

pub(crate) fn russian(word: &mut Word) {
    strip(
        word,
        &[
            (6, "иями оями", 4, ""),
            (
                5,
                "иям иях оях ями оям оьв ами его ему ери ими ого ому ыми оев",
                3,
                "",
            ),
            (
                4,
                "ая яя ях юю ах ею их ия ию ьв ою ую ям ых ея ам ем ей ём ев ий им ое ой ом ов \
                 ые ый ым ми",
                2,
                "",
            ),
            (3, "а е и о у й ы я ь", 1, ""),
        ],
    );
    strip(word, &[(3, "ь и нн", 1, "")]);
}

pub(crate) fn swedish(word: &mut Word) {
    strip(word, &[(4, "s", 1, "")]);
    strip(
        word,
        &[
            (7, "elser heten", 5, ""),
            (6, "arne erna ande else aste orna aren", 4, ""),
            (5, "are ast het", 3, ""),
            (4, "ar er or en at te et", 2, ""),
            (3, "t a e n", 1, ""),
        ],
    );
}

/// `nynorsk` is whether the word is in that and not in Bokmål.
pub(crate) fn norwegian(word: &mut Word, nynorsk: bool) {
    const BOKMAL: &[Rule] = &[
        (7, "heter heten", 5, ""),
        (5, "dom het", 3, ""),
        (7, "elser elsen", 5, ""),
        (6, "ende else este eren", 4, ""),
        (5, "ere est ene", 3, ""),
        (4, "er en et st te", 2, ""),
        (3, "a e n", 1, ""),
    ];
    const NYNORSK: &[Rule] = &[
        (7, "heita", 5, ""),
        (8, "heiter leiken leikar", 6, ""),
        (5, "dom", 3, ""),
        (6, "heit semd leik", 4, ""),
        (7, "elser elsen", 5, ""),
        (6, "ande else aste aren", 4, ""),
        (5, "are ast ene ane", 3, ""),
        (4, "er en et ar te", 2, ""),
        (3, "a e n", 1, ""),
    ];
    strip(word, &[(4, "s", 1, "")]);
    strip(word, if nynorsk { NYNORSK } else { BOKMAL });
}

/// As `norwegian`, but only removes the plural and articles.
pub(crate) fn norwegian_minimal(word: &mut Word, nynorsk: bool) {
    const BOKMAL: &[Rule] = &[(5, "ene", 3, ""), (4, "er en et", 2, ""), (3, "a e", 1, "")];
    const NYNORSK: &[Rule] = &[
        (5, "ene ane", 3, ""),
        (4, "er en et ar", 2, ""),
        (3, "a e", 1, ""),
    ];
    strip(word, &[(4, "s", 1, "")]);
    strip(word, if nynorsk { NYNORSK } else { BOKMAL });
}

pub(crate) fn czech(word: &mut Word) {
    strip(
        word,
        &[
            (7, "atech", 5, ""),
            (6, "ětem etem atům", 4, ""),
            (
                5,
                "ech ich ích ého ěmi emi ému ěte ete ěti eti ího iho ími ímu imu ách ata aty ých \
                 ama ami ové ovi ými",
                3,
                "",
            ),
            (4, "em es ém ím ům at ám os us ým mi ou", 2, ""),
            (3, "a e i o u ů y á é í ý ě", 1, ""),
        ],
    );
    strip(word, &[(5, "ov in ův", 2, "")]);
    let rules: &[Rule] = &[
        (0, "čt", 2, "ck"),
        (0, "št", 2, "sk"),
        (0, "c č", 1, "k"),
        (0, "z ž", 1, "h"),
    ];
    if !strip(word, rules) && word.len() > 1 {
        let at = word.len() - 2;
        match word[at] {
            'e' => {
                word.remove(at);
            }
            'ů' if at > 0 => word[at] = 'o',
            _ => {}
        }
    }
}

pub(crate) fn bulgarian(word: &mut Word) {
    if word.len() < 4 || strip(word, &[(5, "ища", 3, "")]) {
        return;
    }
    strip(
        word,
        &[
            (6, "ият", 3, ""),
            (5, "ът то те та ия", 2, ""),
            (4, "ят", 2, ""),
        ],
    );
    let rules: &[Rule] = &[
        (6, "овци ове", 3, ""),
        (6, "еве", 3, "й"),
        (5, "ища", 3, ""),
        (5, "та", 2, ""),
        (5, "ци", 2, "к"),
        (5, "зи", 2, "г"),
    ];
    if !strip(word, rules) {
        let len = word.len();
        if len > 5 && back(word, 3) == 'е' && ends(word, "и") {
            word[len - 3] = 'я';
            word.pop();
        } else {
            strip(word, &[(4, "си", 2, "х"), (4, "и", 1, "")]);
        }
    }
    if word.len() > 3 {
        strip(word, &[(0, "я", 1, "")]);
        strip(word, &[(0, "а о е", 1, "")]);
    }
    strip(word, &[(4, "ен", 2, "н")]);
    if word.len() > 5 && back(word, 2) == 'ъ' {
        word.remove(word.len() - 2);
    }
}

pub(crate) fn latvian(word: &mut Word) {
    /// For words with more vowels than the first number, endings, and whether the consonant
    /// before them changes.
    const ENDINGS: &[(usize, &str, bool)] = &[
        (3, "ajiem ajai", false),
        (2, "ajam ajām ajos ajās", false),
        (2, "iem", true),
        (2, "ajā ais ai ei", false),
        (1, "ām am ēm īm im um", false),
        (1, "us", true),
        (1, "as ās es", false),
        (1, "os", true),
        (1, "ij īs ēs is ie", false),
        (1, "u a i", true),
        (1, "e ā ē ī ū o", false),
        (0, "s š", false),
    ];
    let is_vowel = |c: &&char| "aeiouāīēū".contains(**c);
    let vowels = word.iter().filter(is_vowel).count();
    let found = ENDINGS.iter().find_map(|(more, endings, soft)| {
        let mut endings = endings.split_ascii_whitespace();
        let ending =
            endings.find(|ending| word.len() >= ending.chars().count() + 3 && ends(word, ending));
        ending
            .filter(|_| vowels > *more)
            .map(|ending| (ending, soft))
    });
    let Some((ending, soft)) = found else {
        return;
    };
    swap(word, ending.chars().count(), "");
    if !soft {
        return;
    }
    if ending.starts_with('u') && strip(word, &[(0, "kš", 1, "st"), (0, "ņņ", 2, "nn")]) {
        return;
    }
    strip(
        word,
        &[
            (0, "pj bj mj vj", 1, ""),
            (0, "šņ", 2, "sn"),
            (0, "žņ", 2, "zn"),
            (0, "šļ", 2, "sl"),
            (0, "žļ", 2, "zl"),
            (0, "ļņ", 2, "ln"),
            (0, "ļļ", 2, "ll"),
            (0, "č", 1, "c"),
            (0, "ļ", 1, "l"),
            (0, "ņ", 1, "n"),
        ],
    );
}

pub(crate) fn brazilian(word: &mut Word) {
    const NOUNS: &[(&str, &str)] = &[
        ("uciones", "u"),
        ("imentos", ""),
        ("amentos", ""),
        ("adores", ""),
        ("adoras", ""),
        // Lucene keeps this one by mistake, but looks no further.
        ("logias", "logias"),
        ("encias", "ente"),
        ("idades", ""),
        ("acoes", ""),
        ("imento", ""),
        ("amento", ""),
        ("adora", ""),
        ("ismos", ""),
        ("istas", ""),
        ("logia", "log"),
        ("ucion", "u"),
        ("encia", "ente"),
        ("mente", ""),
        ("idade", ""),
        ("acao", ""),
        ("ezas", ""),
        ("icos", ""),
        ("icas", ""),
        ("ismo", ""),
        ("avel", ""),
        ("ivel", ""),
        ("ista", ""),
        ("osos", ""),
        ("osas", ""),
        ("ador", ""),
        ("ivas", ""),
        ("ivos", ""),
        ("eza", ""),
        ("ico", ""),
        ("ica", ""),
        ("oso", ""),
        ("osa", ""),
        ("iva", ""),
        ("ivo", ""),
    ];
    const VERBS: &str = "issemos essemos assemos ariamos eriamos iriamos iremos eremos aremos avamos iramos \
         eramos aramos asseis esseis isseis arieis erieis irieis irmos iamos armos ermos \
         areis ereis ireis asses esses isses astes assem essem issem ardes erdes irdes ariam \
         eriam iriam arias erias irias estes istes aveis aria eria iria asse esse isse aste \
         este iste arei erei irei aram eram iram avam arem erem irem ando endo indo arao \
         erao irao adas idas aras eras iras avas ares eres ires ados idos amos emos imos \
         ieis ada ida ara era ira iam ado ido ias ais eis ear ia ei am em ar er ir as es is \
         eu iu ou";
    if !(3..30).contains(&word.len()) {
        return;
    }
    let mut stem: Word = word.iter().flat_map(|c| c.to_lowercase()).collect();
    fold(&mut stem, |c| match c {
        'á' | 'â' | 'ã' => 'a',
        'é' | 'ê' => 'e',
        'í' => 'i',
        'ó' | 'ô' | 'õ' => 'o',
        'ú' | 'ü' => 'u',
        'ç' => 'c',
        'ñ' => 'n',
        c => c,
    });
    let is_mark = |c: Option<&char>| c.is_some_and(|c| "\"'-,;.?!".contains(*c));
    if is_mark(stem.first()) {
        stem.remove(0);
    }
    if is_mark(stem.last()) {
        stem.pop();
    }
    if !(3..30).contains(&stem.len()) {
        return;
    }
    *word = stem;
    if !word.iter().all(|c| is_letter(*c)) {
        return;
    }
    // Endings only count within these parts of the word as it is now.
    let whole = word.clone();
    let first = brazilian_region(&whole);
    let second = brazilian_region(first);
    let verb = brazilian_verb_region(&whole);

    let noun = NOUNS.iter().find(|(ending, _)| ends(second, ending));
    let (adverb, future) = (ends(first, "amente"), "iras ira".split(' '));
    let mut future = future
        .filter(|ending| ends(verb, ending) && ends(&whole[..whole.len() - ending.len()], "e"));
    let mut endings = VERBS.split_ascii_whitespace();
    let altered = if let Some((ending, with)) = noun.filter(|(ending, _)| {
        // The longer endings go first.
        !adverb || ending.len() > 6
    }) {
        swap(word, ending.len(), with);
        true
    } else if adverb {
        swap(word, 6, "");
        true
    } else if let Some(ending) = future.next() {
        swap(word, ending.len(), "ir");
        true
    } else if let Some(ending) = endings.find(|ending| ends(verb, ending)) {
        // Lucene tries to remove another ending in this case.
        if ending != "ira" {
            swap(word, ending.len(), "");
        }
        true
    } else {
        false
    };
    if altered {
        if ends(verb, "ci") {
            strip(word, &[(0, "i", 1, "")]);
        }
    } else if let Some(ending) = "os a i o".split(' ').find(|ending| ends(verb, ending)) {
        swap(word, ending.len(), "");
    }
    if ends(verb, "e") {
        strip(word, &[(0, "e", 1, "")]);
        if ends(verb, "gue") {
            strip(word, &[(0, "u", 1, "")]);
        } else if ends(verb, "cie") {
            strip(word, &[(0, "i", 1, "")]);
        }
    }
}

fn is_brazilian_vowel(c: &char) -> bool {
    matches!(c, 'a' | 'e' | 'i' | 'o' | 'u')
}

/// What follows the first consonant after a vowel.
fn brazilian_region(word: &[char]) -> &[char] {
    let end = word.len().saturating_sub(1);
    let vowel = word[..end].iter().position(is_brazilian_vowel);
    let consonant = vowel.and_then(|vowel| {
        let rest = word[vowel..end].iter();
        Some(vowel + rest.take_while(|c| is_brazilian_vowel(c)).count()).filter(|at| *at < end)
    });
    consonant.map_or(&[], |at| &word[at + 1..])
}

fn brazilian_verb_region(word: &[char]) -> &[char] {
    let end = word.len() - 1;
    let from = |found: Option<usize>| found.map(|at| at + 3);
    let vowel = |at: usize| is_brazilian_vowel(&word[at]);
    let rest = &word[2..end];
    let start = if !vowel(1) {
        from(rest.iter().position(is_brazilian_vowel))
    } else if vowel(0) {
        from(rest.iter().position(|c| !is_brazilian_vowel(c)))
    } else {
        None
    };
    match start {
        Some(start) => &word[start..],
        None => word.get(3..).unwrap_or_default(),
    }
}
