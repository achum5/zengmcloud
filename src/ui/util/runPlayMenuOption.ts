import { confirm } from "./confirm.tsx";
import { toWorker } from "./toWorker.ts";
import { getLevelSideNow } from "./levelSideNow.ts";

// Every way of picking a play menu option (the menu, its keyboard shortcuts, the command palette) goes through here, so an option that needs confirmation gets it however it was picked. Confirmation happens here rather than in the worker, so the worker never waits on the user in the middle of league work.
export const runPlayMenuOption = async (id: string) => {
	const college = getLevelSideNow() === "college";
	// (On the college side, "until draft" closes Stay or Leave and opens
	// the transfer portal.)
	if (id === "untilFreeAgency" || (id === "untilDraft" && college)) {
		const warning = await toWorker(
			"main",
			"getUntilFreeAgencyWarning",
			college ? "college" : undefined,
		);
		if (warning !== undefined) {
			const proceed = await confirm(warning, {
				okText: "Proceed",
			});
			if (!proceed) {
				return;
			}
		}
	}

	await toWorker("playMenu", id as any, undefined);
};
