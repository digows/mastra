/**
 * `betweenTurnsOnly`: a step after a turn's first keeps the memory context the first step built.
 *
 * A turn whose own steps cross the observation threshold would otherwise observe, buffer or activate
 * mid-turn, rewriting the observation system messages and removing messages the model already read.
 * These tests drive real OM + in-memory storage through `turn.step(n).prepare()`.
 */

import type { MastraDBMessage } from '@mastra/core/agent';
import { MessageList } from '@mastra/core/agent';
import { InMemoryMemory, InMemoryDB } from '@mastra/core/storage';
import { describe, it, expect, vi } from 'vitest';

import { ObservationalMemory } from '../observational-memory';

const resourceId = 'resource-between-turns';

function msg(id: string, role: 'user' | 'assistant', text: string, createdAt: Date, threadId: string): MastraDBMessage {
  return {
    id,
    role,
    content: { format: 2, parts: [{ type: 'text', text }] },
    type: 'text',
    createdAt,
    threadId,
    resourceId,
  } as MastraDBMessage;
}

async function setup(threadId: string, betweenTurnsOnly: boolean) {
  const storage = new InMemoryMemory({ db: new InMemoryDB() });
  await storage.saveThread({
    thread: { id: threadId, resourceId, title: 'thread', createdAt: new Date(), updatedAt: new Date() },
  });
  const om = new ObservationalMemory({
    storage,
    scope: 'thread',
    observation: {
      model: 'openai/gpt-4o-mini' as any,
      messageTokens: 10_000,
      bufferTokens: 2_000,
      bufferActivation: 0.8,
      blockAfter: 1.2,
      betweenTurnsOnly,
    },
    reflection: { model: 'openai/gpt-4o-mini' as any, observationTokens: 50_000 },
  });
  const observerCall = vi.spyOn(om.observer, 'call').mockResolvedValue({
    observations: '* observed mid-turn',
    usage: { inputTokens: 1, outputTokens: 1, totalTokens: 2 },
  } as any);
  return { storage, om, observerCall };
}

async function crossThresholdMidTurn(betweenTurnsOnly: boolean) {
  const threadId = `thread-between-turns-${betweenTurnsOnly}`;
  const { storage, om, observerCall } = await setup(threadId, betweenTurnsOnly);
  const t0 = Date.now() - 60_000;
  const earlier = msg('earlier-user', 'user', 'hello '.repeat(300), new Date(t0), threadId);
  const request = msg('request', 'user', 'please run the tool', new Date(t0 + 1000), threadId);
  await storage.saveMessages({ messages: [earlier] });
  const messageList = new MessageList({ threadId, resourceId });
  messageList.add(earlier, 'memory');
  messageList.add(request, 'input');
  const turn = om.beginTurn({ threadId, resourceId, messageList });
  await turn.start();
  const first = await turn.step(0).prepare();
  // The first step's own output crosses blockAfter: without the option, step 1 observes synchronously.
  messageList.add(msg('tool-output', 'assistant', 'data '.repeat(13_000), new Date(), threadId), 'response');
  const second = await turn.step(1).prepare();
  await om.waitForBuffering(threadId, resourceId);
  return { first, second, observerCall, messageList, storage, om, threadId, turn };
}

describe('betweenTurnsOnly', () => {
  it('observes mid-turn without the option', async () => {
    const { second, observerCall, messageList } = await crossThresholdMidTurn(false);
    expect(second.observed).toBe(true);
    expect(observerCall).toHaveBeenCalled();
    expect(messageList.get.all.db().map(m => m.id)).not.toContain('earlier-user');
  });

  it('keeps the first step context and every message for later steps of the turn', async () => {
    const { first, second, observerCall, messageList, storage, threadId } = await crossThresholdMidTurn(true);
    expect(observerCall).not.toHaveBeenCalled();
    expect(second.observed).toBe(false);
    expect(second.buffered).toBe(false);
    expect(second.activated).toBe(false);
    expect(second.systemMessage).toEqual(first.systemMessage);
    expect(messageList.get.all.db().map(m => m.id)).toEqual(['earlier-user', 'request', 'tool-output']);
    // The step still saves what the previous step produced.
    const saved = await storage.listMessages({ threadId, perPage: false });
    expect(saved.messages.map(m => m.id)).toContain('tool-output');
  });

  it('keeps the messages its first step observed for every later step of the turn', async () => {
    const threadId = 'thread-between-turns-step-zero-observation';
    const { storage, om, observerCall } = await setup(threadId, true);
    const t0 = Date.now() - 60_000;
    // Unobserved history already past blockAfter: the first step observes it before the model reads it.
    const history = Array.from({ length: 6 }, (_, index) =>
      msg(`history-${index}`, 'user', `history ${index} `.repeat(700), new Date(t0 + index * 1000), threadId),
    );
    const request = msg('request', 'user', 'please run the tool', new Date(t0 + 10_000), threadId);
    await storage.saveMessages({ messages: history });
    const messageList = new MessageList({ threadId, resourceId });
    messageList.add(history, 'memory');
    messageList.add(request, 'input');
    const turn = om.beginTurn({ threadId, resourceId, messageList });
    await turn.start();
    const first = await turn.step(0).prepare();
    expect(first.observed || first.activated).toBe(true);
    expect(observerCall).toHaveBeenCalled();
    const sent = messageList.get.all.db().map(m => m.id);
    messageList.add(msg('tool-call-1', 'assistant', 'calling the first tool', new Date(), threadId), 'response');
    const second = await turn.step(1).prepare();
    expect(messageList.get.all.db().map(m => m.id)).toEqual([...sent, 'tool-call-1']);
    messageList.add(msg('tool-result-1', 'user', 'first tool result', new Date(), threadId), 'input');
    const third = await turn.step(2).prepare();
    // A later step only appends: removing what the first step sent would rewrite the prompt the model already read.
    expect(messageList.get.all.db().map(m => m.id)).toEqual([...sent, 'tool-call-1', 'tool-result-1']);
    expect(second.systemMessage).toEqual(first.systemMessage);
    expect(third.systemMessage).toEqual(first.systemMessage);
  });

  it('observes at the first step of the next turn', async () => {
    const { om, observerCall, messageList, threadId, turn } = await crossThresholdMidTurn(true);
    await turn.end();
    const next = om.beginTurn({ threadId, resourceId, messageList });
    await next.start();
    const ctx = await next.step(0).prepare();
    await om.waitForBuffering(threadId, resourceId);
    expect(ctx.observed || ctx.activated || ctx.buffered).toBe(true);
    expect(observerCall).toHaveBeenCalled();
  });
});
