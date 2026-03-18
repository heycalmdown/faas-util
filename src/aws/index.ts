import {
  APIGatewayProxyEvent,
  Callback,
  Context,
  SQSBatchItemFailure,
  SQSEvent,
  SQSRecord,
  MSKEvent,
  MSKRecord,
  SelfManagedKafkaRecord,
  SelfManagedKafkaEvent,
  DynamoDBStreamEvent,
  DynamoDBRecord,
  DynamoDBBatchItemFailure,
  AttributeValue,
  type EventBridgeEvent,
  APIGatewayProxyHandler,
} from "aws-lambda";
import { inspect } from "node:util";

let currentRequestId: string | undefined;

export function getCurrentRequestId(): string | undefined {
  return currentRequestId;
}

import { CustomError, StatusError } from "../error";

type FaasAPIEvent = APIGatewayProxyEvent & {
  warming?: boolean;
};

async function retry<T>(
  retriable: () => Promise<T>,
  retried: number = 0,
): Promise<T> {
  try {
    return await retriable();
  } catch (e) {
    if (
      e instanceof StatusError &&
      e.statusCode === 409 &&
      e.message === "retry again" &&
      retried < 10
    ) {
      console.log(`retry(${retried}) with ${e.message}`);
      return retry(retriable, retried + 1);
    }
    throw e;
  }
}

function result(
  statusCode: number,
  body: any,
  origin?: string,
  headers: Record<string, string> = {},
) {
  return {
    statusCode,
    body: JSON.stringify(body),
    headers: {
      "Access-Control-Allow-Headers": "*",
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "OPTIONS,POST,GET",
      ...headers,
    },
  };
}

type Handler<T> = (
  event: FaasAPIEvent,
  context: any,
  callback: any,
) => Promise<T>;
type WrapHandlerReturnOptions = {
  "@statusCode"?: number;
  "@headers"?: Record<string, string>;
};

type ExtendedResponse<T> = T extends void
  ? WrapHandlerReturnOptions | void
  : T & WrapHandlerReturnOptions;

export function wrapHandler<ResType = any>(
  func: Handler<ExtendedResponse<ResType>>,
): APIGatewayProxyHandler {
  return async (_event: APIGatewayProxyEvent, context: any, callback: any) => {
    const event = _event as FaasAPIEvent;
    if (event.warming) return result(202, { warmed: true });
    try {
      currentRequestId = event.requestContext.requestId;

      let statusCode: number = 200;
      const headers: Record<string, string> = {};

      const res = await retry(() => func(event, context, callback));
      if (res && res["@statusCode"] !== undefined) {
        statusCode = res["@statusCode"];
        delete res["@statusCode"];
      }
      if (res && res["@headers"] !== undefined) {
        Object.assign(headers, res["@headers"]);
        delete res["@headers"];
      }
      if (!res) {
        statusCode = 204;
      }
      if (statusCode !== 200) {
        console.log(`[CUSTOM_METRIC] ByHttpStatus: Status code ${statusCode}`);
      }
      return result(statusCode, res, event.headers.origin, headers);
    } catch (e) {
      let statusCode = 500;
      let body = e as any;
      if (e instanceof CustomError) {
        statusCode = e.statusCode;
        body = e.body;
      } else if (e instanceof StatusError) {
        statusCode = e.statusCode;
        body = { message: e.message };
      } else if (isZodLikeError(e)) {
        statusCode = 400;
        body = { message: "Validation failed", errors: e.issues };
      } else if (e instanceof Error) {
        body = { message: e.message };
      }
      if (statusCode !== 404) {
        console.error(e);
      }
      console.log(`[CUSTOM_METRIC] ByHttpStatus: Status code ${statusCode}`);
      return result(statusCode, body, event.headers.origin);
    } finally {
      currentRequestId = undefined;
    }
  };
}

function isZodLikeError(err: unknown): err is {
  issues: Array<{
    path: (string | number)[];
    code: string;
    message: string;
  }>;
} {
  return (
    typeof err === "object" &&
    err !== null &&
    "issues" in err &&
    Array.isArray((err as any).issues)
  );
}

type SQSRecordHandler = (message: SQSRecord) => Promise<void>;
export function wrapSqsHandler(handler: SQSRecordHandler) {
  return async (event: SQSEvent) => {
    if ((event as any).warming) return;

    const batchItemFailures: SQSBatchItemFailure[] = [];

    const results = await Promise.allSettled(event.Records.map(handler));
    results.forEach((r, i) => {
      if (r.status === "rejected") {
        console.error(r.reason);
        batchItemFailures.push({ itemIdentifier: event.Records[i].messageId });
      }
    });

    return { batchItemFailures };
  };
}

type MSKRecordHandler = (message: MSKRecord) => Promise<void>;
export function wrapMskHandler(handler: MSKRecordHandler) {
  return async (e: MSKEvent) => {
    if ((e as any).warming) return;

    await Promise.all(
      Object.keys(e.records).map(async (topic) => {
        const records = e.records[topic];
        const partitions = groupBy(records, (r) => r.partition.toString());
        await Promise.all(
          Object.keys(partitions).map(async (partition) => {
            const records = partitions[partition];

            // process the records in regular sequence
            for (const record of records) {
              await handler(record);
            }
          }),
        );
      }),
    );
    return;
  };
}

type SelfManagedKafkaRecordHandler = (
  message: SelfManagedKafkaRecord,
) => Promise<void>;
export function wrapSelfManagedKafkaHandler(
  handler: SelfManagedKafkaRecordHandler,
) {
  return async (e: SelfManagedKafkaEvent) => {
    if ((e as any).warming) return;

    await Promise.all(
      Object.keys(e.records).map(async (topic) => {
        const records = e.records[topic];
        const partitions = groupBy(records, (r) => r.partition.toString());
        await Promise.all(
          Object.keys(partitions).map(async (partition) => {
            const records = partitions[partition];

            // process the records in regular sequence
            for (const record of records) {
              await handler(record);
            }
          }),
        );
      }),
    );
    return;
  };
}

type DdbRecordHandler = (record: DynamoDBRecord) => Promise<void>;
export function wrapDdbHandler(handler: DdbRecordHandler) {
  return async (event: DynamoDBStreamEvent) => {
    if ((event as any).warming) return;

    const batchItemFailures: DynamoDBBatchItemFailure[] = [];

    const results = await Promise.allSettled(
      event.Records.map(async (r) => {
        await handler(r);
      }),
    );
    results.forEach((r, i) => {
      if (r.status === "rejected") {
        console.error(r.reason);
        const eventID = event.Records[i].eventID;
        if (eventID) {
          batchItemFailures.push({ itemIdentifier: eventID });
        }
      }
    });

    return {
      batchItemFailures,
    };
  };
}

type CloudTrailHandler<TDetail extends object> = (
  record: EventBridgeEvent<"AWS API Call via CloudTrail", TDetail>,
) => Promise<void>;
export function wrapCloudTrailHandler<TDetail extends object>(
  handler: CloudTrailHandler<TDetail>,
) {
  return async (
    event: EventBridgeEvent<"AWS API Call via CloudTrail", TDetail>,
  ) => {
    if ((event as any).warming) return;
    await handler(event);
  };
}

type DeepPartial<T> = T extends object
  ? {
      [P in keyof T]?: DeepPartial<T[P]>;
    }
  : T;

export function context(
  obj: DeepPartial<FaasAPIEvent>,
): [FaasAPIEvent, Context, Callback] {
  return [
    Object.assign({} as FaasAPIEvent, DUMMY_CONTEXT, obj),
    null as any,
    null as any,
  ];
}

const DUMMY_CONTEXT = {
  resource: "/prefix/resources/{resourceId}/subResource",
  path: "/prefix/resources/6/subResource",
  httpMethod: "GET",
  headers: {
    accept: "application/json, text/plain, */*",
    "accept-encoding": "gzip, deflate, br",
    "accept-language": "en-US,en;q=0.9",
    Host: "faas.example.com",
    origin: "http://localhost:8080",
    referer: "http://localhost:8080/",
    "sec-ch-ua":
      '"Not_A Brand";v="99", "Google Chrome";v="109", "Chromium";v="109"',
    "sec-ch-ua-mobile": "?1",
    "sec-ch-ua-platform": '"Android"',
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "cross-site",
    "User-Agent":
      "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.0.0 Mobile Safari/537.36",
    "X-Amzn-Trace-Id": "Root=1-63ccf8b8-24226130381dcfad171018f6",
    "X-Forwarded-For": "121.166.52.90",
    "X-Forwarded-Port": "443",
    "X-Forwarded-Proto": "https",
    "x-jwt": "Bearer ...",
  },
  multiValueHeaders: {
    accept: ["application/json, text/plain, */*"],
    "accept-encoding": ["gzip, deflate, br"],
    "accept-language": ["en-US,en;q=0.9"],
    Host: ["faas.example.com"],
    origin: ["http://localhost:8080"],
    referer: ["http://localhost:8080/"],
    "sec-ch-ua": [
      '"Not_A Brand";v="99", "Google Chrome";v="109", "Chromium";v="109"',
    ],
    "sec-ch-ua-mobile": ["?1"],
    "sec-ch-ua-platform": ['"Android"'],
    "sec-fetch-dest": ["empty"],
    "sec-fetch-mode": ["cors"],
    "sec-fetch-site": ["cross-site"],
    "User-Agent": [
      "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.0.0 Mobile Safari/537.36",
    ],
    "X-Amzn-Trace-Id": ["Root=1-63ccf8b8-24226130381dcfad171018f6"],
    "X-Forwarded-For": ["121.166.52.90"],
    "X-Forwarded-Port": ["443"],
    "X-Forwarded-Proto": ["https"],
    "x-jwt": ["Bearer ..."],
  },
  queryStringParameters: null,
  multiValueQueryStringParameters: null,
  pathParameters: { vendorId: "6" },
  stageVariables: null,
  requestContext: {
    resourceId: "ka38w5",
    authorizer: { principalId: "user", integrationLatency: 29 },
    resourcePath: "/prefix/resources/{resourceId}/subResource",
    httpMethod: "GET",
    extendedRequestId: "fIvM5EkDyQ0FfxA=",
    requestTime: "22/Jan/2023:08:50:00 +0000",
    path: "/prefix/resources/6/subResource",
    accountId: "265590543667",
    protocol: "HTTP/1.1",
    stage: "prod",
    domainPrefix: "faas",
    requestTimeEpoch: 1674377400733,
    requestId: "9e93f097-831e-4a45-8452-7098573e710b",
    identity: {
      cognitoIdentityPoolId: null,
      accountId: null,
      cognitoIdentityId: null,
      caller: null,
      sourceIp: "121.166.52.90",
      principalOrgId: null,
      accessKey: null,
      cognitoAuthenticationType: null,
      cognitoAuthenticationProvider: null,
      userArn: null,
      userAgent:
        "Mozilla/5.0 (Linux; Android 6.0; Nexus 5 Build/MRA58N) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.0.0 Mobile Safari/537.36",
      user: null,
    },
    domainName: "faas.plugo.world",
    apiId: "77aguattt3",
  },
  body: null,
  isBase64Encoded: false,
} as const;

export function makeDummySQSEvent<T = any>(value: T): SQSEvent {
  return {
    Records: [
      {
        body: JSON.stringify(value),
        messageId: "",
        receiptHandle: "",
        attributes: {
          SenderId: "",
          ApproximateFirstReceiveTimestamp: "",
          ApproximateReceiveCount: "",
          SentTimestamp: "",
        },
        messageAttributes: {},
        md5OfBody: "",
        eventSource: "",
        eventSourceARN: "",
        awsRegion: "",
      },
    ],
  };
}

function encodeEvent<T>(event: T): string {
  return Buffer.from(JSON.stringify(event)).toString("base64");
}

export function makeDummyMskEvent<T = any>(topic: string, value: T): MSKEvent {
  return {
    eventSource: "aws:kafka",
    eventSourceArn: "",
    bootstrapServers: "",
    records: {
      [topic]: [
        {
          topic,
          partition: 0,
          offset: 0,
          timestamp: 1672881766156,
          timestampType: "CREATE_TIME",
          key: "Ng==",
          value: encodeEvent(value),
          headers: [],
        },
      ],
    },
  };
}

export function makeDummyKafkaEvent<T = any>(
  topic: string,
  value: T,
): SelfManagedKafkaEvent {
  return {
    eventSource: "SelfManagedKafka",
    bootstrapServers: "",
    records: {
      [topic]: [
        {
          topic,
          partition: 0,
          offset: 0,
          timestamp: 1672881766156,
          timestampType: "CREATE_TIME",
          key: "Ng==",
          value: encodeEvent(value),
          headers: [],
        },
      ],
    },
  };
}

export function makeDummyDdbEvent<T extends { [key: string]: AttributeValue }>({
  newImage,
  oldImage,
}: {
  newImage?: T;
  oldImage?: T;
}): DynamoDBStreamEvent {
  let eventName: DynamoDBRecord["eventName"] = "MODIFY";
  if (!oldImage && !newImage)
    throw new Error(
      "oldImage and newImage cannot be undefined at the same time",
    );
  if (!oldImage) eventName = "INSERT";
  if (!newImage) eventName = "REMOVE";
  return {
    Records: [
      {
        eventID: "2eb512a0f698059acd836d94a7b34c08",
        eventName,
        eventSource: "aws:dynamodb",
        dynamodb: {
          ApproximateCreationDateTime: 1715069341,
          NewImage: newImage,
          OldImage: oldImage,
          SequenceNumber: "400000000041224741377",
          SizeBytes: 263,
          StreamViewType: "NEW_AND_OLD_IMAGES",
        },
      },
    ],
  };
}

export async function runIfLocal(
  module: NodeModule,
  handler: ReturnType<typeof wrapHandler>,
  context: Parameters<typeof handler>,
  options?: {
    logHeaders?: boolean;
  },
) {
  if (process.env.AWS_LAMBDA_FUNCTION_NAME) return;
  if (require.main !== module) return;

  try {
    const res = await handler(...context);
    if (!res || typeof res === "string" || !res.body) return;
    console.log(
      res.statusCode,
      inspect(JSON.parse(res.body), { depth: null, colors: true }),
    );
    if (options?.logHeaders) {
      console.log(res.headers);
    }
    return res;
  } catch (e) {
    console.error(e);
  } finally {
    process.exit();
  }
}

export async function runIfLocalVoid<T extends (...args: any) => any>(
  module: NodeModule,
  handler: ReturnType<T>,
  context: Parameters<T>,
) {
  if (process.env.AWS_LAMBDA_FUNCTION_NAME) return;
  if (require.main !== module) return;

  try {
    await handler(...context);
  } catch (e) {
    console.error(e);
  } finally {
    process.exit();
  }
}

const groupBy = <T, K extends keyof any>(
  array: T[],
  keyFn: (item: T) => K,
): Record<K, T[]> => {
  return array.reduce(
    (acc, item) => {
      const key = keyFn(item);
      (acc[key] ||= []).push(item);
      return acc;
    },
    {} as Record<K, T[]>,
  );
};
