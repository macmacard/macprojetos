import re
from pathlib import Path
from typing import Iterable

from langchain_core.documents import Document
from langchain_chroma import Chroma
from langchain_openai import OpenAIEmbeddings


CHUNK_PATTERN = re.compile(r"^(?P<chunk_id>\d+)_(?P<title>.+)\.txt$")


def load_chunks(chunks_dir: str | Path) -> list[Document]:
    chunks_path = Path(chunks_dir)
    documents: list[Document] = []
    for chunk_file in sorted(chunks_path.glob("*.txt")):
        match = CHUNK_PATTERN.match(chunk_file.name)
        if not match:
            continue
        chunk_id = match.group("chunk_id")
        title = match.group("title").replace("_", " ").strip()
        text = chunk_file.read_text(encoding="utf-8").strip()
        if not text:
            continue
        documents.append(
            Document(
                page_content=text,
                metadata={
                    "chunk_id": chunk_id,
                    "title": title,
                    "source": chunk_file.name,
                },
            )
        )
    if not documents:
        raise ValueError(f"Nenhum chunk valido encontrado em {chunks_path}.")
    return documents


def build_vector_store(
    chunks_dir: str | Path,
    embeddings: OpenAIEmbeddings,
    persist_directory: str | Path,
    collection_name: str,
) -> Chroma:
    documents = load_chunks(chunks_dir)
    return Chroma.from_documents(
        documents=documents,
        embedding=embeddings,
        collection_name=collection_name,
        persist_directory=str(persist_directory),
        collection_metadata={"hnsw:space": "cosine"},
        ids=[document.metadata["chunk_id"] for document in documents],
    )


def load_vector_store(
    embeddings: OpenAIEmbeddings,
    persist_directory: str | Path,
    collection_name: str,
) -> Chroma:
    return Chroma(
        embedding_function=embeddings,
        collection_name=collection_name,
        persist_directory=str(persist_directory),
        collection_metadata={"hnsw:space": "cosine"},
    )
