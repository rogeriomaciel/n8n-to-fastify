import type { N8nItem } from './n8n-helper';
import type { PollingRun, WorkflowContext } from './workflow-context';

interface OrderedBatch {
  items: N8nItem[];
  order: number[];
}

interface OrderedInputs {
  inputs: N8nItem[][];
  order: number[];
}

interface WaitingRun {
  inputs: N8nItem[][];
  received: number;
}

interface WaitingMerge {
  order: number[];
  runs: WaitingRun[];
}

interface Delivery extends OrderedBatch {
  input: number;
  priority: number;
}

export interface BatchEdge {
  source: string;
  output: number;
  input: number;
  priority: number;
  fallback: number;
}

function compareOrder(left: number[], right: number[]): number {
  for (let i = 0; i < Math.min(left.length, right.length); i++) {
    if (left[i] !== right[i]) return left[i] - right[i];
  }
  return left.length - right.length;
}

function compareDelivery(a: Delivery, b: Delivery): number {
  // The native stack receives a producer's edges in reverse execution order.
  return compareOrder(a.order, b.order) || b.priority - a.priority;
}

/**
 * Reconstructs v1 delivery order for Append inputs while the compiled nodes
 * evaluate in dependency order. A run's order records its depth-first path.
 * Incomplete runs wait until the normal pass and its downstream work drain.
 * Each new pass processes only batches delivered since the preceding pass.
 */
export class AppendBatches {
  private readonly outputOrders = new Map<string, Map<number, number[][]>>();
  private readonly consumed = new Map<string, number[]>();
  private readonly waiting = new Map<string, WaitingMerge>();
  private deferred?: { node: string; run: OrderedInputs };
  private phase = 0;

  constructor(
    private readonly ctx: WorkflowContext,
    private readonly parents: ReadonlyMap<string, string[]>,
  ) {}

  async runPhases(run: (initial: boolean) => Promise<void>): Promise<void> {
    await run(true);
    for (let next = this.nextWaitingMerge(); next; next = this.nextWaitingMerge()) {
      const [node, merge] = next;
      const pending = merge.runs.shift()!;
      if (!merge.runs.length) this.waiting.delete(node);
      this.deferred = { node, run: { inputs: pending.inputs, order: [++this.phase, ...merge.order] } };
      await run(false);
      this.deferred = undefined;
    }
  }

  private nextWaitingMerge(): [string, WaitingMerge] | undefined {
    return [...this.waiting]
      .filter(([node]) => !this.parents.get(node)?.some(parent => this.waiting.has(parent)))
      .sort((a, b) => compareOrder(a[1].order, b[1].order))[0];
  }

  private read(edge: BatchEdge): OrderedBatch[] {
    const orders = this.outputOrders.get(edge.source)?.get(edge.output);
    return this.ctx.getNodeOutputBatches(edge.source, edge.output).filter(batch => batch.length > 0).map((items, index) => ({
      items,
      order: orders?.[index] ?? [0, edge.fallback, index],
    }));
  }

  private readNew(node: string, edges: BatchEdge[]): Array<{ edge: BatchEdge; batch: OrderedBatch }> {
    const offsets = this.consumed.get(node) ?? [];
    this.consumed.set(node, offsets);
    return edges.flatMap((edge, index) => {
      const batches = this.read(edge);
      const available = batches.slice(offsets[index] ?? 0);
      offsets[index] = batches.length;
      return available.map(batch => ({ edge, batch }));
    });
  }

  inputs(node: string, edges: BatchEdge[]): OrderedBatch[] {
    return this.readNew(node, edges).map(({ edge, batch }) => ({
      items: batch.items,
      order: [...batch.order, edge.priority],
    }));
  }

  private deliveries(node: string, edges: BatchEdge[]): Delivery[] {
    return this.readNew(node, edges)
      .map(({ edge, batch }) => ({ ...batch, input: edge.input, priority: edge.priority }));
  }

  hasNewInputs(node: string, edges: BatchEdge[]): boolean {
    const offsets = this.consumed.get(node) ?? [];
    return edges.some((edge, index) => this.read(edge).length > (offsets[index] ?? 0));
  }

  recordMergedOutput(node: string, edges: BatchEdge[]): void {
    // Single-run Merge mappers carry the last contributing delivery.
    let latest: Delivery | undefined;
    for (const delivery of this.deliveries(node, edges)) {
      if (!latest || compareDelivery(delivery, latest) > 0) latest = delivery;
    }
    const orders = new Map<number, number[][]>();
    if (latest) {
      const order = [...latest.order, latest.priority];
      for (const port of this.ctx.getActiveOutputIndexes(node)) orders.set(port, [order]);
    }
    this.outputOrders.set(node, orders);
  }

  append(node: string, edges: BatchEdge[]): OrderedBatch[] {
    return this.mergeInputs(node, edges).map(({ inputs, order }) => ({ items: inputs.flat(), order }));
  }

  async runMerge(
    node: string,
    runs: OrderedInputs[],
    execute: (inputs: N8nItem[][]) => Promise<void>,
  ): Promise<void> {
    const batches = runs.map(({ inputs, order }) => ({ items: inputs.flat(), order }));
    let index = 0;
    await this.run(node, batches, () => execute(runs[index++].inputs));
  }

  mergeInputs(node: string, edges: BatchEdge[]): OrderedInputs[] {
    const arrivals = this.deliveries(node, edges).sort(compareDelivery);
    const inputCount = edges.reduce((count, edge) => Math.max(count, edge.input + 1), 0);
    const ready: OrderedInputs[] = [];
    if (this.deferred?.node === node) {
      ready.push(this.deferred.run);
      this.deferred = undefined;
    }
    for (const arrival of arrivals) {
      const order = [...arrival.order, arrival.priority];
      let merge = this.waiting.get(node);
      if (!merge) {
        // Waiting runs are flushed in delivery order, including sibling edge order.
        merge = { order: [...arrival.order, -1, -arrival.priority], runs: [] };
        this.waiting.set(node, merge);
      }
      let pending = merge.runs.find(run => run.inputs[arrival.input] === undefined);
      if (!pending) {
        pending = { inputs: [], received: 0 };
        merge.runs.push(pending);
      }
      pending.inputs[arrival.input] = arrival.items;
      pending.received++;
      if (pending.received === inputCount) {
        ready.push({ inputs: pending.inputs, order });
        merge.runs.splice(merge.runs.indexOf(pending), 1);
        if (!merge.runs.length) this.waiting.delete(node);
      }
    }
    return ready.sort((a, b) => compareOrder(a.order, b.order));
  }

  async runPollingLoop(
    plan: PollingRun,
    entry: BatchEdge,
    retryPriority: number,
    execute: (items: N8nItem[], assertCanRetry: () => void) => Promise<void>,
  ): Promise<void> {
    const batches = this.inputs(plan.decision, [entry]);
    if (!batches.length) return;
    const previous = this.outputOrders.get(plan.decision);
    const orders = previous ?? new Map<number, number[][]>();
    await this.ctx.runPollingLoop(plan, batches.map(batch => batch.items), execute, (port, inputIndex, attempt) => {
      const portOrders = orders.get(port) ?? [];
      // Each retry is a descendant of the previous decision's retry edge.
      const retryPath = Array<number>(attempt - 1).fill(retryPriority);
      portOrders.push([...batches[inputIndex].order, ...retryPath]);
      orders.set(port, portOrders);
    }, previous !== undefined);
    this.outputOrders.set(plan.decision, orders);
  }

  async run(node: string, batches: OrderedBatch[], execute: (items: N8nItem[]) => Promise<void>): Promise<void> {
    if (!batches.length) return;
    const previous = this.outputOrders.get(node);
    const orders = previous ?? new Map<number, number[][]>();
    let index = 0;
    await this.ctx.runNodeBatches(node, batches.map(batch => batch.items), async items => {
      const { order } = batches[index++];
      await execute(items);
      for (const port of this.ctx.getActiveOutputIndexes(node)) {
        if (!this.ctx.getNodeOutput(node, port)?.length) continue;
        const portOrders = orders.get(port) ?? [];
        portOrders.push(order);
        orders.set(port, portOrders);
      }
    }, previous !== undefined);
    this.outputOrders.set(node, orders);
  }
}
