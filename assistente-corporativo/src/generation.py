from langchain_core.documents import Document
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import HumanMessage, SystemMessage


NO_CONTEXT_RESPONSE = (
    "A documentação disponibilizada não contém informações suficientes "
    "para responder a essa pergunta. Portanto, não é possível confirmar "
    "a resposta com base na política fornecida."
)


SYSTEM_PROMPT = """Voce é um assistente corporativo especialista na política fictícia de viagens.

Regras obrigatorias:
1. Responda exclusivamente com os trechos fornecidos no contexto.
2. Nao utilize conhecimento externo nem complete lacunas com suposicoes.
3. Cite os chunks utilizados no formato [chunk-006].
4. Se a pergunta pedir calculo ou combinar regras, use somente os dados presentes no contexto.
5. Quando o contexto nao conter informacao suficiente, use exatamente a mensagem:
"A documentação disponibilizada não contém informações suficientes para responder a essa pergunta. Portanto, não é possível confirmar a resposta com base na política fornecida."
6. Nao mencione que a empresa e ficticia ou que os documentos sao exemplos."""


def build_context(documents: list[Document]) -> str:
    if not documents:
        return ""
    parts = []
    for document in documents:
        chunk_id = document.metadata.get("chunk_id", "desconhecido")
        title = document.metadata.get("title", "")
        parts.append(
            f"[chunk-{chunk_id} | {title}]\n{document.page_content}"
        )
    return "\n\n".join(parts)


def generate_answer(
    llm: BaseChatModel,
    question: str,
    documents: list[Document],
) -> str:
    context = build_context(documents)
    if not context:
        return NO_CONTEXT_RESPONSE

    messages = [
        SystemMessage(content=SYSTEM_PROMPT),
        HumanMessage(
            content=(
                f"Contexto recuperado:\n{context}\n\n"
                f"Pergunta do colaborador:\n{question}"
            )
        ),
    ]
    response = llm.invoke(messages)
    return str(response.content).strip()
