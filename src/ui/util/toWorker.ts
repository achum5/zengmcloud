import { promiseWorker } from "./promiseWorker.ts";
import { askSent } from "./pendingAsks.ts";
import { readAnswer } from "../../common/notDone.ts";
import type { WorkerAPICategory } from "../../worker/api/index.ts";
import type api from "../../worker/api/index.ts";
import { registerGlobal } from "../../common/registerGlobal.ts";

type API = typeof api;

// https://stackoverflow.com/a/70818666/786644
type ParametersUnconstrained<T> = T extends (...args: infer P) => unknown
	? P
	: never;
type ReturnTypeUnconstrained<T> = T extends (...args: any) => infer P
	? P
	: never;

export const toWorker = <
	Type extends WorkerAPICategory,
	Name extends keyof API[Type],
	Func extends API[Type][Name],
>(
	type: Type,
	name: Name,
	param: ParametersUnconstrained<Func>[0],
): Promise<ReturnTypeUnconstrained<Func>> => {
	const answered = askSent(`${type}.${String(name)}`);
	const asked = promiseWorker.postMessage([type, name, param]);
	asked.then(answered, answered);
	return asked.then(readAnswer) as any;
};

registerGlobal({ toWorker });
