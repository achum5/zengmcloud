import { GAME_NAME } from "../../common/constants.ts";

// An online league comes onto a device from its copy (worker/core/sync/
// joinLeague.ts). With none there yet, how often it's looked for.
export const LOOK_AGAIN_MS = 5_000;

export const WaitingForCopy = () => (
	<p>Waiting for somebody in this league to open it. Keep this page open.</p>
);

export const CopyIsNewer = () => (
	<>
		<p>This league is from a newer version of {GAME_NAME}.</p>
		<button
			type="button"
			className="btn btn-primary"
			onClick={() => {
				location.reload();
			}}
		>
			Update
		</button>
	</>
);
