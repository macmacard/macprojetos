import argparse
from pathlib import Path

from langchain_openai import ChatOpenAI, OpenAIEmbeddings

from .config import Settings
from .graph import build_assistant_graph
from .indexing import build_vector_store, load_vector_store


def create_app(settings: Settings, project_dir: Path):
    if not settings.openai_api_key:
        raise RuntimeError(
            "OPENAI_API_KEY nao configurada. Copie .env.example para .env "
            "e informe sua chave."
        )

    embeddings = OpenAIEmbeddings(
        model=settings.embedding_model,
        api_key=settings.openai_api_key,
    )
    persist_directory = (
        project_dir / settings.chroma_persist_directory
        if not Path(settings.chroma_persist_directory).is_absolute()
        else Path(settings.chroma_persist_directory)
    )

    if persist_directory.exists():
        vector_store = load_vector_store(
            embeddings,
            persist_directory,
            settings.chroma_collection_name,
        )
    else:
        vector_store = build_vector_store(
            project_dir / "chunks",
            embeddings,
            persist_directory,
            settings.chroma_collection_name,
        )

    llm = ChatOpenAI(
        model=settings.chat_model,
        api_key=settings.openai_api_key,
        temperature=0,
    )
    graph = build_assistant_graph(vector_store, llm, settings.top_k)
    return graph


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Assistente RAG para a politica corporativa de viagens."
    )
    parser.add_argument("question", nargs="*", help="Pergunta para o assistente")
    parser.add_argument(
        "--top-k",
        type=int,
        default=None,
        help="Quantidade de chunks recuperados",
    )
    parser.add_argument(
        "--reindex",
        action="store_true",
        help="Recriar o indice vetorial antes da pergunta",
    )
    args = parser.parse_args()

    settings = Settings.from_env()
    top_k = args.top_k if args.top_k is not None else settings.top_k
    if top_k < 1:
        parser.error("Top-K deve ser maior ou igual a 1.")

    project_dir = Path(__file__).resolve().parent.parent
    if args.reindex:
        if not settings.openai_api_key:
            raise RuntimeError("OPENAI_API_KEY nao configurada.")
        embeddings = OpenAIEmbeddings(
            model=settings.embedding_model,
            api_key=settings.openai_api_key,
        )
        persist_directory = (
            project_dir / settings.chroma_persist_directory
            if not Path(settings.chroma_persist_directory).is_absolute()
            else Path(settings.chroma_persist_directory)
        )
        build_vector_store(
            project_dir / "chunks",
            embeddings,
            persist_directory,
            settings.chroma_collection_name,
        )

    app = create_app(settings, project_dir)

    if args.question:
        question = " ".join(args.question)
        result = app.invoke({"question": question, "top_k": top_k})
        print(result["answer"])
        print("\nChunks recuperados:")
        for document in result["documents"]:
            print(
                f"- {document.metadata['chunk_id']} "
                f"{document.metadata['title']}"
            )
        return

    print("Assistente corporativo. Digite 'sair' para encerrar.")
    while True:
        question = input("\nPergunta: ").strip()
        if question.lower() in {"sair", "exit", "quit"}:
            break
        if not question:
            continue
        result = app.invoke({"question": question, "top_k": top_k})
        print(f"\nResposta:\n{result['answer']}")
        print("\nChunks recuperados:")
        for document in result["documents"]:
            print(
                f"- {document.metadata['chunk_id']} "
                f"{document.metadata['title']}"
            )


if __name__ == "__main__":
    main()
