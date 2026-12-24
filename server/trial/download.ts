// node server/trial/download.ts CODE TIMES: a browser takes a league's whole room
// from Google again and again (downloadPage.ts). How much that is, beside what
// Google counts of it (server/usage.ts).

import { chromium } from "playwright";
import { build } from "rolldown";

const [code, times] = process.argv.slice(2) as [string, string];
const { output } = await build({
	input: "server/trial/downloadPage.ts",
	platform: "browser",
	output: { format: "esm", codeSplitting: false },
	logLevel: "warn",
	write: false,
});
const browser = await chromium.launch(
	process.env.CI ? { channel: "chrome" } : {},
);
const page = await browser.newPage();
page.on("pageerror", (error) => {
	console.error(error);
});
await page.route("https://device.test/", (route) =>
	route.fulfill({ contentType: "text/html", body: "<title>A device</title>" }),
);
await page.goto("https://device.test/");
await page.evaluate(
	(asked) => {
		(globalThis as any).asked = asked;
	},
	{
		apiKey: process.env.API_KEY,
		projectId: process.env.PROJECT,
		code,
		times: Number(times),
	},
);
await page.addScriptTag({ type: "module", content: output[0].code });
await page.waitForFunction("globalThis.read", undefined, { timeout: 120_000 });
console.log(await page.evaluate("globalThis.read"));
await browser.close();
