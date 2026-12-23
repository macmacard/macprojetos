import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:
    openai_api_key: str
    embedding_model: str
    chat_model: str
    chroma_persist_directory: str
    chroma_collection_name: str
    top_k: int

    @classmethod
    def from_env(cls) -> "Settings":
        top_k = int(os.getenv("TOP_K", "5"))
        if top_k < 1:
            raise ValueError("TOP_K deve ser maior ou igual a 1.")
        return cls(
            openai_api_key=os.getenv("OPENAI_API_KEY", ""),
            embedding_model=os.getenv(
                "OPENAI_EMBEDDING_MODEL", "text-embedding-3-small"
            ),
            chat_model=os.getenv("OPENAI_CHAT_MODEL", "gpt-4o-mini"),
            chroma_persist_directory=os.getenv(
                "CHROMA_PERSIST_DIRECTORY", ".chroma"
            ),
            chroma_collection_name=os.getenv(
                "CHROMA_COLLECTION_NAME", "travel_policy"
            ),
            top_k=top_k,
        )
