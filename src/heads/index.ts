// THE 3D HEADS BUILT OFF THE PAGE: each player's head with depth, from his
// face's drawing in layers (see ui/views/LiveGame/court3d/headWorker.ts).
import "../common/polyfills.ts";
import { serveHeads } from "../ui/views/LiveGame/court3d/headWorker.ts";

// WHAT MAKES THEM, for the page to know by this script's text (see
// headStore.ts headsMade): put in as it is built (see
// tools/lib/rolldownPlugins/headsMade.ts).
(globalThis as { headsMadeBy?: string }).headsMadeBy =
	"heads made by __HEADS_MADE__.";

serveHeads();
