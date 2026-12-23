# X-ASR Local Model Guide

`bili-live-mcp` uses **X-ASR-zh-en** (bilingual Chinese/English Zipformer transducer ONNX, Apache-2.0) running purely on CPU via `sherpa-onnx`. Model files are not committed to Git.

- **Overseas / Default source (Hugging Face)**: <https://huggingface.co/GilgameshWind/X-ASR-zh-en>
- **China mirror (ModelScope)**: <https://www.modelscope.ai/Gilgamesh-J/X-ASR-zh-en>

## Automatic Download (Docker / Container)

When using `Dockerfile` / `container_entrypoint.py`, the default `chunk-1920ms-model` (~587 MiB) is downloaded and SHA-256 verified automatically on first boot into `data/models/xasr/chunk-1920ms-model/`.

- Set `XASR_DOWNLOAD_SOURCE=huggingface` (default, ideal for overseas servers) or `XASR_DOWNLOAD_SOURCE=modelscope`.
- Set `BILI_MCP_AUTO_DOWNLOAD_XASR=0` to disable automatic download.

## Manual Download

Place one or more `chunk-<N>ms-model` folders under `data/models/xasr/` (or set `XASR_MODEL_ROOT`):

```text
data/models/xasr/
└── chunk-1920ms-model/
    ├── tokens.txt            (~58 KB)
    ├── encoder-1920ms.onnx   (~566 MB)
    ├── decoder-1920ms.onnx   (~11 MB)
    └── joiner-1920ms.onnx    (~10 MB)
```

Supported chunk sizes: `160`, `480`, `960`, `1920` (default `1920`, highest accuracy).
