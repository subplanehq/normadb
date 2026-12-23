"""Embeds texts with all-MiniLM-L6-v2 on the CPU. Mean pooling, unit length."""
import numpy as np, onnxruntime as ort, tokenizers

def model(d):
    t = tokenizers.Tokenizer.from_file(d + '/tokenizer.json'); t.enable_truncation(256); t.enable_padding()
    return t, ort.InferenceSession(d + '/model.onnx', providers=['CPUExecutionProvider'])

def embed(m, texts, batch=64):
    t, s = m; out = np.zeros((len(texts), 384), np.float32); order = np.argsort([len(x) for x in texts])
    for i in range(0, len(texts), batch):
        ix = order[i:i + batch]; e = t.encode_batch([texts[j] for j in ix])
        ids, mask = np.array([x.ids for x in e], np.int64), np.array([x.attention_mask for x in e], np.int64)
        h = s.run(None, {'input_ids': ids, 'attention_mask': mask, 'token_type_ids': np.zeros_like(ids)})[0]
        v = (h * mask[..., None]).sum(1) / mask.sum(1, keepdims=True); out[ix] = v / np.linalg.norm(v, axis=1, keepdims=True)
    return out
