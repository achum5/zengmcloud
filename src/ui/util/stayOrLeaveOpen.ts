import { local } from "./local.ts";

// Stay or Leave is open (the college offseason's first step, from the pros'
// draft lottery): its menu link shows only then (Alex, 2026-12-08).
export const stayOrLeaveOpen = () =>
	local.getState().collegePhase?.stage === "stayOrLeave";
