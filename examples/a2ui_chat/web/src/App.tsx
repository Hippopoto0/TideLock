import { useEffect, useRef, useState } from "react";
import { MessageProcessor } from "@a2ui/web_core";
import { basicCatalog } from "@a2ui/web_core/catalogs/basic/v1";
import { A2uiSurface } from "@a2ui/react";
import { Loader2, Send, Sparkles, Waves } from "lucide-react";

import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { ScrollArea } from "@/components/ui/scroll-area";

type ChatEntry = { id: number; role: "user" | "assistant" | "system"; text: string; streaming?: boolean };

const SUGGESTIONS = [
  "Plan a morning in Kyoto",
  "Something quiet with great coffee",
  "Plan around the rain",
];

export default function App() {
  const [entries, setEntries] = useState<ChatEntry[]>([]);
  const [surfaces, setSurfaces] = useState<any[]>([]);
  const [draft, setDraft] = useState("");
  const [busy, setBusy] = useState(false);
  const [stage, setStage] = useState<string | null>(null);
  const [runId, setRunId] = useState<string | null>(null);
  const idRef = useRef(0);
  const bottomRef = useRef<HTMLDivElement>(null);

  const actionRef = useRef<(action: any) => Promise<void>>(async () => {});
  const processorRef = useRef<MessageProcessor | null>(null);
  if (!processorRef.current) {
    processorRef.current = new MessageProcessor(
      [basicCatalog] as any,
      (action: any) => actionRef.current(action)
    );
  }
  const processor = processorRef.current;

  useEffect(() => {
    const sync = () => setSurfaces(Array.from((processor.model as any).surfacesMap.values()));
    const created = (processor as any).onSurfaceCreated?.(sync);
    const deleted = (processor as any).onSurfaceDeleted?.(sync);
    sync();
    return () => {
      created?.unsubscribe?.();
      deleted?.unsubscribe?.();
    };
  }, [processor]);

  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: "smooth", block: "end" });
  }, [entries, surfaces, busy]);

  function append(role: ChatEntry["role"], text: string) {
    idRef.current += 1;
    const id = idRef.current;
    setEntries((prev) => [...prev, { id, role, text }]);
  }

  async function callApi(path: string, body: unknown): Promise<any> {
    const res = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || `request failed (${res.status})`);
    return data;
  }

  function processWireMessages(messages: any[]) {
    // A surface from an earlier turn may be re-created; delete it first so
    // the processor accepts the new createSurface instead of erroring.
    const existing: Map<string, unknown> = (processor.model as any).surfacesMap;
    const safe = messages.flatMap((message: any) => {
      const surfaceId = message?.createSurface?.surfaceId;
      return surfaceId && existing.has(surfaceId)
        ? [{ version: message.version ?? "1.0", deleteSurface: { surfaceId } }, message]
        : [message];
    });
    (processor as any).processMessages(safe);
  }

  async function applyResponse(data: any) {
    if (Array.isArray(data.messages) && data.messages.length > 0) {
      processWireMessages(data.messages);
    }
    if (data.runId) setRunId(data.runId);
    if (data.answerText) append("assistant", data.answerText);
  }

  function stageLabel(eventType: string, event: any): string {
    if (eventType === "ToolCalled") return `Searching (${event?.tool ?? "tool"})…`;
    if (eventType === "ToolResult") return "Composing UI…";
    if (eventType === "StepStarted") return `Running ${event?.node ?? "step"}…`;
    if (eventType === "StepCompleted") return "Composing UI…";
    return "Agent is composing UI…";
  }

  async function sendTextStream(text: string): Promise<boolean> {
    let res: Response;
    try {
      res = await fetch("/api/chat/stream", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ text }),
      });
    } catch {
      return false;
    }
    if (!res.ok || !res.body) return false;
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    let streamingId: number | null = null;
    const appendStreamDelta = (delta: string) => {
      if (!delta) return;
      if (streamingId === null) {
        idRef.current += 1;
        streamingId = idRef.current;
        const id = streamingId;
        setEntries((prev) => [...prev, { id, role: "assistant", text: "", streaming: true }]);
      }
      const id = streamingId;
      setEntries((prev) => prev.map((e) => (e.id === id ? { ...e, text: e.text + delta } : e)));
    };
    const dropStreaming = () => {
      if (streamingId !== null) {
        const id = streamingId;
        setEntries((prev) => prev.filter((e) => e.id !== id));
        streamingId = null;
      }
    };
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const blocks = buffer.split("\n\n");
      buffer = blocks.pop() ?? "";
      for (const block of blocks) {
        const dataLine = block.split("\n").find((l) => l.startsWith("data:"));
        if (!dataLine) continue;
        let data: any;
        try {
          data = JSON.parse(dataLine.slice(5).trim());
        } catch {
          continue;
        }
        if (data.kind === "progress" && data.eventType === "StepOutputPartial") {
          const value = data.event?.value;
          if (typeof value === "string") {
            // Plain-text streaming: append the delta to the live preview.
            appendStreamDelta(value);
            setStage("Streaming response…");
            continue;
          }
          // Incremental A2UI messages: render the surface as it composes.
          dropStreaming();
          const messages = Array.isArray(value) ? value : value ? [value] : [];
          if (messages.length > 0) {
            try {
              processWireMessages(messages);
            } catch {
              /* partial batches may reference a surface still forming */
            }
          }
          setStage("Composing UI…");
        } else if (data.kind === "progress") {
          setStage(stageLabel(data.eventType, data.event));
        } else if (data.kind === "text") {
          appendStreamDelta(String(data.delta ?? ""));
        } else if (data.kind === "result") {
          dropStreaming();
          setStage(null);
          await applyResponse(data);
          return true;
        } else if (data.kind === "error") {
          dropStreaming();
          append("system", `Error: ${data.error}`);
          return true;
        }
      }
    }
    dropStreaming();
    return false;
  }

  async function sendText(text: string) {
    const trimmed = text.trim();
    if (!trimmed || busy) return;
    append("user", trimmed);
    setDraft("");
    setBusy(true);
    setStage("Agent is composing UI…");
    try {
      const streamed = await sendTextStream(trimmed);
      if (!streamed) {
        await applyResponse(await callApi("/api/chat", { text: trimmed }));
      }
    } catch (err) {
      append("system", `Error: ${err instanceof Error ? err.message : String(err)}`);
    } finally {
      setBusy(false);
      setStage(null);
    }
  }

  actionRef.current = async (action: any) => {
    append("system", `↪ action ${action.name} ${JSON.stringify(action.context ?? {})}`);
    setBusy(true);
    try {
      await applyResponse(
        await callApi("/api/action", {
          surfaceId: action.surfaceId,
          action: { name: action.name, context: action.context ?? {} },
          dataModel: {},
        })
      );
    } catch (err) {
      append("system", `Error: ${err instanceof Error ? err.message : String(err)}`);
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="flex h-screen flex-col bg-background">
      <header className="flex items-center gap-3 border-b border-border bg-card/80 px-4 py-3 backdrop-blur">
        <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-primary text-primary-foreground shadow-sm">
          <Waves className="h-5 w-5" />
        </div>
        <div className="min-w-0">
          <div className="truncate font-semibold leading-tight">TideLock × A2UI chat</div>
          <div className="truncate text-xs text-muted-foreground">
            The agent emits live UI — click its buttons, it resumes the run
          </div>
        </div>
        <div className="ml-auto flex items-center gap-2">
          <Badge variant="secondary" className="hidden sm:inline-flex">A2UI v1.0</Badge>
          {runId ? (
            <Badge variant="outline" className="hidden font-mono md:inline-flex">
              {runId.slice(0, 20)}…
            </Badge>
          ) : null}
        </div>
      </header>

      <ScrollArea className="flex-1">
        <div className="mx-auto w-full max-w-3xl space-y-4 px-4 py-6">
          {entries.length === 0 && surfaces.length === 0 ? (
            <Card className="border-dashed">
              <CardHeader>
                <CardTitle className="flex items-center gap-2">
                  <Sparkles className="h-5 w-5 text-primary" />
                  Ask for a plan — get an interface, not a paragraph
                </CardTitle>
                <CardDescription>
                  The TideLock agent below composes its answer from the A2UI basic catalog.
                  Buttons it draws send actions back, and the run resumes from a checkpoint.
                </CardDescription>
              </CardHeader>
              <CardContent className="flex flex-wrap gap-2">
                {SUGGESTIONS.map((suggestion) => (
                  <Button key={suggestion} variant="secondary" size="sm" onClick={() => void sendText(suggestion)}>
                    {suggestion}
                  </Button>
                ))}
              </CardContent>
            </Card>
          ) : null}

          {entries.map((entry) =>
            entry.role === "user" ? (
              <div key={entry.id} className="flex justify-end">
                <div className="max-w-[80%] rounded-2xl rounded-br-sm bg-primary px-4 py-2 text-sm text-primary-foreground shadow-sm">
                  {entry.text}
                </div>
              </div>
            ) : entry.role === "system" ? (
              <div key={entry.id} className="text-center font-mono text-xs text-muted-foreground">
                {entry.text}
              </div>
            ) : entry.streaming ? (
              <div key={entry.id} className="flex justify-start">
                <div className="max-w-[85%] overflow-hidden rounded-2xl rounded-bl-sm border bg-card px-4 py-2 font-mono text-[11px] leading-relaxed text-muted-foreground shadow-sm">
                  <div className="max-h-28 overflow-hidden whitespace-pre-wrap break-all opacity-70">
                    {entry.text}
                  </div>
                </div>
              </div>
            ) : (
              <div key={entry.id} className="flex justify-start">
                <div className="max-w-[85%] rounded-2xl rounded-bl-sm border bg-card px-4 py-2 text-sm shadow-sm">
                  {entry.text}
                </div>
              </div>
            )
          )}

          {surfaces.map((surface: any) => (
            <div
              key={surface.id}
              className="a2ui-surface-host rounded-xl border bg-card p-4 shadow-sm"
            >
              <A2uiSurface surface={surface} />
            </div>
          ))}

          {busy ? (
            <div className="flex items-center gap-2 text-sm text-muted-foreground">
              <Loader2 className="h-4 w-4 animate-spin text-primary" />
              {stage ?? "Agent is composing UI…"}
            </div>
          ) : null}
          <div ref={bottomRef} />
        </div>
      </ScrollArea>

      <form
        className="border-t border-border bg-card/80 px-4 py-3 backdrop-blur"
        onSubmit={(event) => {
          event.preventDefault();
          void sendText(draft);
        }}
      >
        <div className="mx-auto flex w-full max-w-3xl gap-2">
          <Input
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
            placeholder="Ask for a plan…"
            disabled={busy}
            className="flex-1 bg-background"
          />
          <Button type="submit" disabled={busy || draft.trim() === ""}>
            {busy ? <Loader2 className="animate-spin" /> : <Send />}
            Send
          </Button>
        </div>
        <p className="pt-2 text-center text-[11px] text-muted-foreground">
          Powered by TideLock checkpoints · A2UI v1.0 · button actions resume via fork + edit
        </p>
      </form>
    </div>
  );
}
