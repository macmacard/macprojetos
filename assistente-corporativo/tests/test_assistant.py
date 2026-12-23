from pathlib import Path

from langchain_core.documents import Document

from src.generation import generate_answer, NO_CONTEXT_RESPONSE
from src.indexing import load_chunks
from src.retrieval import rerank_documents


class StubChatModel:
    def invoke(self, messages):
        class Response:
            content = "Resposta baseada no contexto."
        return Response()


def test_loads_all_chunks():
    chunks_dir = Path(__file__).resolve().parent.parent / "chunks"
    documents = load_chunks(chunks_dir)
    assert len(documents) == 15
    assert documents[5].metadata["chunk_id"] == "006"
    assert documents[5].metadata["title"] == "alimentacao"


def test_reranking_prioritizes_overlapping_terms():
    documents = [
        Document(
            page_content="Regras gerais de viagens.",
            metadata={"chunk_id": "001"},
        ),
        Document(
            page_content="O limite de hospedagem e R$ 350 por diaria.",
            metadata={"chunk_id": "005"},
        ),
    ]
    reranked = rerank_documents(
        "Qual o limite de hospedagem da viagem?",
        documents,
    )
    assert reranked[0].metadata["chunk_id"] == "005"


def test_no_context_returns_safe_response():
    response = generate_answer(StubChatModel(), "Pergunta", [])
    assert response == NO_CONTEXT_RESPONSE


def test_generation_receives_context():
    document = Document(
        page_content="O limite de alimentacao e R$ 120 por dia.",
        metadata={"chunk_id": "006", "title": "alimentacao"},
    )
    response = generate_answer(StubChatModel(), "Qual o limite?", [document])
    assert response == "Resposta baseada no contexto."
