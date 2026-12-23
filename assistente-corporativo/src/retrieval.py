from langchain_core.documents import Document


def retrieve_documents(
    vector_store,
    question: str,
    top_k: int,
) -> list[Document]:
    return vector_store.similarity_search(question, k=top_k)


def rerank_documents(
    question: str,
    documents: list[Document],
) -> list[Document]:
    """Reordena por combinação simples de palavras relevantes e recuperação vetorial."""
    question_terms = {
        term.lower()
        for term in question.replace("?", " ").replace(",", " ").split()
        if len(term) >= 4
    }

    scored: list[tuple[int, int, Document]] = []
    for position, document in enumerate(documents):
        text_terms = set(document.page_content.lower().split())
        overlap = len(question_terms.intersection(text_terms))
        scored.append((overlap, -position, document))

    scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return [item[2] for item in scored]
