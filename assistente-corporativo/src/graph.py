from typing import Callable, TypedDict

from langchain_core.documents import Document
from langchain_core.language_models.chat_models import BaseChatModel
from langgraph.graph import END, StateGraph

from .generation import generate_answer
from .retrieval import rerank_documents, retrieve_documents


class AssistantState(TypedDict, total=False):
    question: str
    top_k: int
    documents: list[Document]
    answer: str


def build_assistant_graph(
    vector_store,
    llm: BaseChatModel,
    top_k: int = 5,
):
    def retrieve(state: AssistantState) -> AssistantState:
        k = state.get("top_k", top_k)
        documents = retrieve_documents(vector_store, state["question"], k)
        return {"documents": documents}

    def rerank(state: AssistantState) -> AssistantState:
        documents = rerank_documents(state["question"], state["documents"])
        return {"documents": documents}

    def generate(state: AssistantState) -> AssistantState:
        answer = generate_answer(llm, state["question"], state["documents"])
        return {"answer": answer}

    graph = StateGraph(AssistantState)
    graph.add_node("retrieve", retrieve)
    graph.add_node("rerank", rerank)
    graph.add_node("generate", generate)
    graph.set_entry_point("retrieve")
    graph.add_edge("retrieve", "rerank")
    graph.add_edge("rerank", "generate")
    graph.add_edge("generate", END)
    return graph.compile()


def build_testable_assistant_graph(
    retrieve_fn: Callable,
    rerank_fn: Callable,
    generate_fn: Callable,
):
    def retrieve(state: AssistantState) -> AssistantState:
        documents = retrieve_fn(state["question"], state.get("top_k", 5))
        return {"documents": documents}

    def rerank(state: AssistantState) -> AssistantState:
        documents = rerank_fn(state["question"], state["documents"])
        return {"documents": documents}

    def generate(state: AssistantState) -> AssistantState:
        return {"answer": generate_fn(state["question"], state["documents"])}

    graph = StateGraph(AssistantState)
    graph.add_node("retrieve", retrieve)
    graph.add_node("rerank", rerank)
    graph.add_node("generate", generate)
    graph.set_entry_point("retrieve")
    graph.add_edge("retrieve", "rerank")
    graph.add_edge("rerank", "generate")
    graph.add_edge("generate", END)
    return graph.compile()
