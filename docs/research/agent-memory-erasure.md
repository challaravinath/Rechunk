# Agent memory erasure: research notes

December 2026

These are my notes from looking at how agent memory is stored and deleted, before I added agent memory to [ROADMAP.md](../../ROADMAP.md). They say what I read, what I found, and what that means for Rechunk. Everything below is about the code I read at the commits named here. These projects change, so a later version may work differently.

## Why agent memory

The roadmap already says that agents save their own memories from conversations, so personal data gets stored without anyone deciding to store it. One conversation can end up in several places: the raw messages, facts pulled out of them, summaries, entity records, and the vectors for each of those. When someone asks for their data to be removed, the question is whether the removal reaches all of those copies, and whether anyone can show what was checked.

Rechunk already handles a similar shape for documents. It keeps a subject index of keyed ids, freezes an erasure plan, deletes in batches, resumes a plan that stopped, and signs a receipt only after every planned delete has succeeded. So I wanted to see whether the same model fits agent memory, and where it does not.

## What I read

Python and TypeScript libraries:

- Mem0, [mem0ai/mem0](https://github.com/mem0ai/mem0) at commit [`01e7109`](https://github.com/mem0ai/mem0/tree/01e71093f862b7a76d83384433f7be3a955da06e). I read `delete`, `delete_all`, `_delete_memory` and `reset` in [`mem0/memory/main.py`](https://github.com/mem0ai/mem0/blob/01e71093f862b7a76d83384433f7be3a955da06e/mem0/memory/main.py#L1883-L1958), and the history and messages tables in [`mem0/memory/storage.py`](https://github.com/mem0ai/mem0/blob/01e71093f862b7a76d83384433f7be3a955da06e/mem0/memory/storage.py#L68-L142).
- Graphiti, [getzep/graphiti](https://github.com/getzep/graphiti) at commit [`3141503`](https://github.com/getzep/graphiti/tree/3141503f1d3bd4890addd024bfb9ea498719c238). I read [`remove_episode`](https://github.com/getzep/graphiti/blob/3141503f1d3bd4890addd024bfb9ea498719c238/graphiti_core/graphiti.py#L2394-L2465), which removes an episode, keeps facts that other episodes also support, deletes entities that only that episode mentioned, and rebuilds the summaries of the entities that stay.
- LangMem, [langchain-ai/langmem](https://github.com/langchain-ai/langmem) at commit [`fe6d15e`](https://github.com/langchain-ai/langmem/tree/fe6d15e70d8bb0747683be4ac251f7841d8fafad). I read the delete action of the memory tool in [`src/langmem/knowledge/tools.py`](https://github.com/langchain-ai/langmem/blob/fe6d15e70d8bb0747683be4ac251f7841d8fafad/src/langmem/knowledge/tools.py#L288-L295).

.NET libraries:

- Semantic Kernel memory, [microsoft/semantic-kernel](https://github.com/microsoft/semantic-kernel) at commit [`f63e0ed`](https://github.com/microsoft/semantic-kernel/tree/f63e0ed87184485933684c2178660f161731f73e). I read [`ISemanticTextMemory.RemoveAsync`](https://github.com/microsoft/semantic-kernel/blob/f63e0ed87184485933684c2178660f161731f73e/dotnet/src/SemanticKernel.Abstractions/Memory/ISemanticTextMemory.cs#L71-L80), which removes a memory by collection and key.
- Kernel Memory, [microsoft/kernel-memory](https://github.com/microsoft/kernel-memory) at commit [`8fc4e16`](https://github.com/microsoft/kernel-memory/tree/8fc4e16f31257faa34c5e368f8e99b45df7e4049). Its README says it is an archived research project. I read [`DeleteDocumentAsync`](https://github.com/microsoft/kernel-memory/blob/8fc4e16f31257faa34c5e368f8e99b45df7e4049/service/Abstractions/IKernelMemory.cs#L139-L148) and [`DeleteDocumentHandler`](https://github.com/microsoft/kernel-memory/blob/8fc4e16f31257faa34c5e368f8e99b45df7e4049/service/Core/Handlers/DeleteDocumentHandler.cs#L40-L61), which delete a document's records from the memory databases and its files from document storage.
- Mem0Sharp, [jihadkhawaja/mem0sharp](https://github.com/jihadkhawaja/mem0sharp) at commit [`d189fc6`](https://github.com/jihadkhawaja/mem0sharp/tree/d189fc69cc6b2a8a0acdfa15b911f9ab4fb3f08f), published on NuGet as MagiCore. I read [`DeleteAsync`](https://github.com/jihadkhawaja/mem0sharp/blob/d189fc69cc6b2a8a0acdfa15b911f9ab4fb3f08f/src/MagiCore/Application/MemoryService.Lifecycle.cs#L141-L152), which deletes one memory by id.
- Agent Memory for .NET, [joslat/agent-memory-dotnet](https://github.com/joslat/agent-memory-dotnet) at commit [`64674bf`](https://github.com/joslat/agent-memory-dotnet/tree/64674bfd2af31ab28e12b5fe314bea22b2e1250f). I read [`ForgetAsync`](https://github.com/joslat/agent-memory-dotnet/blob/64674bfd2af31ab28e12b5fe314bea22b2e1250f/tools/AgentMemory.Native/Composition/WriteComposition.cs#L181-L187), which closes a fact so recall no longer returns it and keeps it as history, and [`EraseOwnerAsync`](https://github.com/joslat/agent-memory-dotnet/blob/64674bfd2af31ab28e12b5fe314bea22b2e1250f/tools/AgentMemory.Native/Composition/WriteComposition.cs#L235-L245), which deletes every node of one owner, with a count of what is left in [`RemainingAsync`](https://github.com/joslat/agent-memory-dotnet/blob/64674bfd2af31ab28e12b5fe314bea22b2e1250f/tools/AgentMemory.Native/Composition/WriteComposition.cs#L254-L264).
- The Agent Framework Mem0 provider, [microsoft/agent-framework](https://github.com/microsoft/agent-framework) at commit [`99d0048`](https://github.com/microsoft/agent-framework/tree/99d0048a17d780267ad11fde49e21ba48cbeab88). I read [`Mem0Client.ClearMemoryAsync`](https://github.com/microsoft/agent-framework/blob/99d0048a17d780267ad11fde49e21ba48cbeab88/dotnet/src/Microsoft.Agents.AI.Mem0/Mem0Client.cs#L115-L139), which sends a delete for one scope combination (application, agent, thread or user) to the Mem0 service. I also looked at [ChatHistoryMemoryProvider](https://github.com/microsoft/agent-framework/blob/99d0048a17d780267ad11fde49e21ba48cbeab88/dotnet/src/Microsoft.Agents.AI/Memory/ChatHistoryMemoryProvider.cs), which stores and searches chat history through the agent's context provider hooks.

## What I found

In the memory libraries I read, deletion usually works on one stored item by key, on every item in one scope or for one owner, or on one document. That is a reasonable unit for the store itself.

What I did not find, in the code I read at these commits, is a record of lineage from a source to the memories derived from it that a deletion can follow across stores, or a receipt that lists every store that was checked, what was removed, and what was not covered. Some of the libraries keep a history of changes, and some keep derived text such as summaries. Graphiti rebuilds entity summaries from the episodes that remain when an episode is removed, which is the kind of step a shared derived item needs.

This is not a judgement on these projects. Each one is built to store and recall memory, and deletion is one part of that. The part I am interested in is the accounting around deletion, which is what Rechunk already does for documents.

## Prior art: ForgetSafe

[ForgetSafe](https://github.com/neuroxyz/forgetsafe) is a Python project that works on this problem directly. At commit [`3bbf8be`](https://github.com/neuroxyz/forgetsafe/tree/3bbf8be46a0ca9453c9e7cdff03af606276457b1) it records which memory item came from which, follows that lineage when something is forgotten, and can rebuild derived items from the inputs that remain ([`forget/rederive.py`](https://github.com/neuroxyz/forgetsafe/blob/3bbf8be46a0ca9453c9e7cdff03af606276457b1/src/forgetsafe/forget/rederive.py)). It writes the steps of a request ahead of time and can resume them after a crash ([`forget/execute.py`](https://github.com/neuroxyz/forgetsafe/blob/3bbf8be46a0ca9453c9e7cdff03af606276457b1/src/forgetsafe/forget/execute.py#L233-L255)). It issues a deletion certificate signed with Ed25519 that carries ids, counts and check results, and never the forgotten content ([`verify/certificate.py`](https://github.com/neuroxyz/forgetsafe/blob/3bbf8be46a0ca9453c9e7cdff03af606276457b1/src/forgetsafe/verify/certificate.py#L1-L6)). It ships integrations for Mem0, Letta and LangGraph. It is MIT licensed.

ForgetSafe showed me that lineage, resumable steps, and a signed record of what was and was not removed belong together. Rechunk would not copy its design. It would reuse what Rechunk already has for documents and apply it to memories that live in .NET stores.

## What this means for Rechunk

I tested each piece against Rechunk's model: source documents, revisions, chunks, vectors, the subject index, erasure plans, receipts and the stores.

**In scope.** Governance for vector-backed agent memory. A memory stored in a Microsoft.Extensions.VectorData collection is a chunk with a scope, a source and subject refs. Rechunk can link it to its subjects on the write path, erase a subject across the registered memory collections with the existing plans, resume after a crash, and sign a receipt with the existing key provider. The receipt also lists what is not covered. The integration points are Microsoft.Extensions.VectorData, which Rechunk already has a sink for, and Microsoft Agent Framework context providers. This is planned for 1.0.0.

**Stretch.** Two parts need something new:

- Rebuilding shared derived items, such as a summary built from more than one person's data. This needs lineage between memory items, and a rebuild step that calls a function the host supplies. Rechunk would not summarize anything itself.
- Adapters for memory engines that are not plain vector collections, such as Agent Memory for .NET and Mem0 through its API. These need an adapter contract, and the receipt has to say what the engine itself keeps.

These are listed under 1.x, and each one goes ahead only if it still passes this fit test when I get there.

**Out.** Extracting memories, summarizing, ranking, or retrieving them. That is the job of a memory engine. Rechunk works with memory engines rather than replacing them.

## What this is not

- Rechunk would remove what it registered and what its adapters cover. A copy written outside those paths is listed as not covered, not claimed as removed.
- A fact about a person that is implied by another person's retained memory is not something Rechunk can find.
- Whether an erasure meets a legal obligation stays with the user's own legal advice, as the roadmap principles already say.
- I did not run these libraries. I read their code at the commits above.
