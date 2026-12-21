import { toUIWithoutWaiting } from "../../util/index.ts";
import type { SyncTransport } from "./types.ts";
import { syncDebugLog } from "./debugLog.ts";

// The page beats the step this run holds while the step runs
// (common/stepBeat.ts). Started once the claim is granted, before the step
// takes the worker; stopped when the turn ends, whatever way it ends.

let beating: string | undefined;

export const startStepBeat = async (
	transport: SyncTransport,
	step: { stageKey: string; step: number; run: string; leaseMs: number },
): Promise<void> => {
	let target;
	try {
		target = await transport.claimBeatTarget?.(step.leaseMs);
	} catch (error) {
		syncDebugLog("phaseReady:beat-unavailable", { error: String(error) });
		return;
	}
	if (!target) {
		return;
	}
	beating = `${step.stageKey}:${step.step}`;
	toUIWithoutWaiting("stepBeat", [
		{
			start: {
				...target,
				draftKey: step.stageKey,
				run: step.run,
				pick: step.step,
				until: Date.now() + step.leaseMs,
			},
		},
	]);
};

export const stopStepBeat = () => {
	if (beating === undefined) {
		return;
	}
	beating = undefined;
	toUIWithoutWaiting("stepBeat", [{ stop: true }]);
};
