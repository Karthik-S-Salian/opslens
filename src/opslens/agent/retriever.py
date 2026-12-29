"""LangChain retriever for the hybrid semantic + full-text SQL search."""

from __future__ import annotations

from typing import Any

from langchain_core.callbacks import (
    AsyncCallbackManagerForRetrieverRun,
    CallbackManagerForRetrieverRun,
)
from langchain_core.documents import Document
from langchain_core.retrievers import BaseRetriever
from sqlalchemy import text

HYBRID_SQL = """
WITH sem AS (
    SELECT id,
        row_number() OVER (ORDER BY embedding <=> CAST(:vec AS halfvec)) AS rn
    FROM doc_chunks
    WHERE org_id = :org AND embedding IS NOT NULL
    ORDER BY embedding <=> CAST(:vec AS halfvec)
    LIMIT :candidates
), lex AS (
    SELECT id, row_number() OVER (
        ORDER BY ts_rank_cd(tsv, websearch_to_tsquery('english', :q)) DESC
    ) AS rn
    FROM doc_chunks
    WHERE org_id = :org AND tsv @@ websearch_to_tsquery('english', :q)
    LIMIT :candidates
)
SELECT c.id, c.content, d.title, d.kind, sum(1.0 / (:rrf + f.rn)) AS score
FROM (SELECT id, rn FROM sem UNION ALL SELECT id, rn FROM lex) f
JOIN doc_chunks c ON c.id = f.id
JOIN documents d ON d.id = c.document_id
WHERE d.kind = ANY(:kinds)
GROUP BY c.id, c.content, d.title, d.kind
ORDER BY score DESC
LIMIT :k
"""


class HybridChunkRetriever(BaseRetriever):
    resources: Any
    llm: Any
    org_id: str
    kinds: tuple[str, ...]
    k: int = 5
    candidates: int = 50
    rrf_k: int = 60

    def _get_relevant_documents(
        self, query: str, *, run_manager: CallbackManagerForRetrieverRun
    ) -> list[Document]:
        raise NotImplementedError("HybridChunkRetriever is async-only; use ainvoke()")

    async def _aget_relevant_documents(
        self, query: str, *, run_manager: AsyncCallbackManagerForRetrieverRun
    ) -> list[Document]:
        vector = (await self.llm.embed([query]))[0]
        async with self.resources.db.connect() as conn:
            rows = (
                (
                    await conn.execute(
                        text(HYBRID_SQL),
                        {
                            "vec": "[" + ",".join(f"{v:.6f}" for v in vector) + "]",
                            "q": query,
                            "org": self.org_id,
                            "kinds": list(self.kinds),
                            "k": self.k,
                            "candidates": self.candidates,
                            "rrf": self.rrf_k,
                        },
                    )
                )
                .mappings()
                .all()
            )
        return [
            Document(
                page_content=row["content"],
                metadata={
                    "id": str(row["id"]),
                    "title": row["title"],
                    "kind": row["kind"],
                    "score": float(row["score"]),
                    "org_id": self.org_id,
                },
            )
            for row in rows
        ]
