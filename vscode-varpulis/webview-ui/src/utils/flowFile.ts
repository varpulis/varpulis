import { FlowNode, FlowState, StreamOperation, isPatternNodeData, isStreamNodeData } from '../types/flow';

/** A `.forecast()` in a flow file of an older editor, argument by argument: on a sequence */
interface SavedForecast {
  mode?: string;
  confidence?: string;
  horizon?: string;
  warmup?: string;
  maxDepth?: string;
}

/** The same among the operations of a stream */
interface SavedOperation extends StreamOperation {
  forecastMode?: string;
  forecastConfidence?: string;
  forecastHorizon?: string;
  forecastWarmup?: string;
  forecastMaxDepth?: string;
}

/** Read a flow file (.vflow). A forecast saved argument by argument becomes its text; saved with none, it goes. */
export function readFlowFile(text: string): Partial<FlowState> {
  const state: Partial<FlowState> = JSON.parse(text);
  return { ...state, nodes: state.nodes?.map(readNode) };
}

function readNode(node: FlowNode): FlowNode {
  if (isPatternNodeData(node.data)) {
    const saved: unknown = node.data.forecast;
    if (typeof saved !== 'object') return node;
    const args = forecastArgs({ ...saved });
    return { ...node, data: { ...node.data, forecast: args && `.forecast(${args})` } };
  }
  if (isStreamNodeData(node.data)) {
    const operations = node.data.operations.flatMap((op: SavedOperation): StreamOperation[] => {
      if (op.type !== 'forecast' || op.forecastArgs !== undefined) return [op];
      const args = forecastArgs({
        mode: op.forecastMode,
        confidence: op.forecastConfidence,
        horizon: op.forecastHorizon,
        warmup: op.forecastWarmup,
        maxDepth: op.forecastMaxDepth,
      });
      return args ? [{ type: 'forecast', forecastArgs: args }] : [];
    });
    return { ...node, data: { ...node.data, operations } };
  }
  return node;
}

function forecastArgs(saved: SavedForecast): string {
  return [
    saved.mode && `mode: "${saved.mode}"`,
    saved.confidence && `confidence: ${saved.confidence}`,
    saved.horizon && `horizon: ${saved.horizon}`,
    saved.warmup && `warmup: ${saved.warmup}`,
    saved.maxDepth && `max_depth: ${saved.maxDepth}`,
  ].filter(Boolean).join(', ');
}
