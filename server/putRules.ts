import { call } from "./googleCalls.ts";
import { rulesVersion } from "./rules.ts";

const API = "https://firebaserules.googleapis.com";

// The rooms' rules as this build has them, where the project's are older.
export const putRules = async (project: string, rules: string) => {
	const ask = async (path: string, method?: string, body?: unknown) =>
		(
			await call(API, false, `/v1/${path}`, {
				method,
				body: body === undefined ? undefined : JSON.stringify(body),
			})
		).json() as any;
	const release = `projects/${project}/releases/cloud.firestore`;
	const { rulesetName } = await ask(release);
	const { source } = await ask(rulesetName);
	if (rulesVersion(source.files[0].content) >= rulesVersion(rules)) {
		return false;
	}
	const { name } = await ask(`projects/${project}/rulesets`, "POST", {
		source: { files: [{ name: "firestore.rules", content: rules }] },
	});
	await ask(release, "PATCH", {
		release: { name: release, rulesetName: name },
	});
	return true;
};
