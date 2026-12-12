"""Étapes Spark ML sérialisables, communes à l'entraînement et à l'inférence."""
from pyspark.ml.feature import HashingTF, IDF, NGram, RegexTokenizer, SQLTransformer, StopWordsRemover

NORMALIZED = "normalized_v3"
NEGATIONS = {"no", "not", "nor", "never", "neither", "none", "nothing", "nowhere", "cannot"}


def normalization():
    # Les expressions brutes SQL transmettent les antislashs à la regex Java.
    value = "lower(translate(coalesce(text, ''), '’‘', repeat(chr(39), 2)))"
    for pattern, replacement in [
        (r"https?://\S+|www\.\S+", " "),
        (r"\b\d{1,3}(?:\.\d{1,3}){3}\b", " "),
        (r"\bcan.t\b|\bcannot\b", "can not"),
        (r"\bwon.t\b", "will not"),
        (r"n't\b", " not"),
        (r"[^\p{L}\p{M}'!?]+", " "),
        (r"!+", " ! "),
        (r"\?+", " ? "),
        (r"\s+", " "),
    ]:
        value = f"regexp_replace({value}, r\"{pattern}\", '{replacement}')"
    return SQLTransformer(statement=f"SELECT *, trim({value}) AS {NORMALIZED} FROM __THIS__")


def feature_stages(ngrams, dimensions, remove_stop_words):
    stages = [
        normalization(),
        RegexTokenizer(inputCol=NORMALIZED, outputCol="tokens_v3", pattern=r"\s+"),
    ]
    words = "tokens_v3"
    if remove_stop_words:
        stop_words = sorted(set(StopWordsRemover.loadDefaultStopWords("english")) - NEGATIONS)
        stages.append(StopWordsRemover(inputCol=words, outputCol="filtered_v3", stopWords=stop_words))
        words = "filtered_v3"
    inputs = [words]
    for n in range(2, ngrams + 1):
        output = f"ngrams_{n}"
        stages.append(NGram(n=n, inputCol=words, outputCol=output))
        inputs.append(output)
    stages.append(SQLTransformer(statement=f"SELECT *, concat({', '.join(inputs)}) AS terms_v3 FROM __THIS__"))
    stages.extend([
        HashingTF(inputCol="terms_v3", outputCol="tf_v3", numFeatures=dimensions),
        IDF(inputCol="tf_v3", outputCol="features", minDocFreq=2),
    ])
    return stages
