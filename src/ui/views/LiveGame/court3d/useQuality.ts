import { useSyncExternalStore } from "react";
import { onQuality, qualityHere, type Quality } from "./quality.ts";

// (Apart from quality.ts, which the court's own threads read too: none of
// React in them.)
export const useQuality = (): Quality =>
	useSyncExternalStore(onQuality, qualityHere);
