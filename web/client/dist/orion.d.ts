/** The WebSocket subprotocol that carries Orion's frames. */
export declare const PROTOCOL = "orion.v1";
/** The protocol level from which a board sends a subscriber what was published before it. */
export declare const HISTORY_LEVEL = 8;
/** The protocol level from which a board says its host name and takes one. */
export declare const HOST_NAME_LEVEL = 11;
/** The type of a topic's field. */
export declare enum FieldType {
    Bool = 1,
    Int = 2,
    Float = 3,
    Text = 4,
    Bytes = 5,
    FloatArray = 6,
    IntArray = 7
}
/** One field of a topic. A sample belongs to one, by its place in the list. */
export interface Field {
    name: string;
    type: FieldType;
    unit?: string;
    typeName?: string;
}
/** A topic as its publisher declared it. */
export interface Declaration {
    name: string;
    fields: Field[];
    history: number;
    expiryMs: number;
    maxPayload: number;
}
/** One sample of one field. */
export interface Sample {
    /** Which field, by its place in the declaration. */
    field: number;
    /** The time it belongs to, in nanoseconds. */
    time: bigint;
    /** Whether later samples depend on this one: a key frame. */
    othersDepend: boolean;
    /** Published before the subscriber asked: sent from the topic's history. */
    history: boolean;
    /**
     * On the first sample sent from history, when something before it may be missing: what was
     * asked reached past what the topic still keeps or past what could be sent, or the cursor
     * is from before the board last started.
     */
    truncated: boolean;
    payload: Uint8Array;
}
/**
 * Where a subscriber is in a topic: the newest time it has read, and how many samples at
 * exactly that time. Good on the board whose start it names, and across the page's
 * reconnects: given back in `Back.after`, the board sends what was missed while away.
 */
export interface Cursor {
    /** The newest time read, in nanoseconds. */
    time: bigint;
    /** How many samples at exactly `time` were read. */
    n: number;
    /** The board's boot the time counts from. */
    boot: bigint;
}
/**
 * What a subscriber asks of what was published before it subscribed. Nothing asked is
 * samples from now on. What matches is sent first, oldest first, each marked `history`, then
 * what is published from then on, with nothing lost or sent twice at the seam.
 */
export interface Back {
    /** Samples published up to this long before subscribing. 0 for no such bound. */
    withinMs?: number;
    /** At most this many of each field's. 0 for no count; with neither of the others, this many of each field's newest. */
    count?: number;
    /** Carry on from where a subscriber was: `Subscription.cursor()`. */
    after?: Cursor | null;
}
/** Where a topic is. */
export declare enum Status {
    Live = 1,
    PublisherGone = 2,
    Waiting = 3
}
/** How an action ended. */
export declare enum Outcome {
    Succeeded = 1,
    Failed = 2,
    Rejected = 3,
    TimedOut = 4,
    Cancelled = 5,
    /** Told to stop, and its program did not say how it ended in time: it may have been done. */
    Indeterminate = 6
}
/** An action to run: against a node or a resource, or this board if neither is said. */
export interface Action {
    name: string;
    node?: string;
    resource?: string;
    args?: Uint8Array;
    /** When to give up, in milliseconds from now. */
    deadlineMs?: number;
}
/** How an action is doing. */
export interface Progress {
    percent: number;
    message: string;
    data: Uint8Array;
}
/** How an action ended. */
export interface Result {
    outcome: Outcome;
    /** The action's own status code, as it and its callers agree; 0 if it gave none. */
    code: number;
    output: Uint8Array;
    detail: string;
}
/**
 * The board's host name: the kernel's, and `<name>.local`, never its node name; the one it
 * had from its image, still answered as `<default>.local`; and what was not done, in words
 * (`hostname not set: no login helper`), empty when all was.
 */
export interface HostNameNow {
    name: string;
    default: string;
    said: string;
}
/** A request the board refused, with its stable code. */
export declare class Refused extends Error {
    readonly code: number;
    constructor(code: number, detail: string);
}
/**
 * A wait that ran past the ceiling `setReply` gave it. The connection is fine: the answer was
 * slow.
 */
/**
 * The comm core answered the hello with no: the page's roles or its wire revision. An answer,
 * so connecting again does not change it, and `Orion.connect` stops trying.
 */
export declare class TurnedAway extends Error {
    constructor(message: string);
}
/**
 * Asked of a board too old to know it: its protocol level is below the one needed. Nothing was
 * sent.
 */
export declare class TooOld extends Error {
    readonly level: number;
    readonly needed: number;
    constructor(level: number, needed: number);
}
/** How long `Orion.connect` waits between tries: a way in is tried again soon, and never backed off. */
export declare const CONNECT_AGAIN_MS = 250;
export declare class TimedOut extends Error {
    readonly ceilingMs: number;
    constructor(ceilingMs: number);
}
/**
 * How a wait for an answer is bounded, from `setReply` on. `{ alive: false }`, the default,
 * waits until the answer comes or the connection ends. `{ alive: true }` also ends the
 * connection when nothing at all has come from the board for its idle time: the window the
 * board declared when it welcomed this page (`comm.idle_ms`, three heartbeats unless set), not
 * a number of this page's. The page pings every half heartbeat and the board answers each, so
 * a board that is running is never silent that long. With `ceilingMs`, each wait begun from
 * then on also fails with `TimedOut` that long after it began.
 */
export type Reply = {
    alive: false;
} | {
    alive: true;
    ceilingMs?: number;
};
/** CRC-32C, as every frame ends with. */
export declare function crc32c(bytes: Uint8Array): number;
/** A subscription to a topic. */
export declare class Subscription {
    private readonly orion;
    readonly topic: string;
    /** @internal */
    readonly onsample: (sample: Sample) => void;
    /** The topic as it was declared, once it has been. */
    declaration: Declaration | null;
    status: Status;
    /** Called when the topic is declared, goes live, or its publisher goes. */
    onstatus: ((status: Status) => void) | null;
    /** @internal */
    handle: number | null;
    /** @internal The board's boot, from its answer. */
    boot: bigint;
    private place;
    /** @internal */
    constructor(orion: Orion, topic: string, 
    /** @internal */
    onsample: (sample: Sample) => void);
    /** Ends the subscription. */
    close(): void;
    /** Where it is in the topic, once it has read a sample; `Back.after` carries on from it. */
    cursor(): Cursor | null;
    /** @internal It read a sample of `time`. */
    saw(time: bigint): void;
}
/** A topic this page publishes. */
export declare class Publisher {
    private readonly orion;
    /** @internal */
    readonly handle: number;
    /** How many subscribers the topic has. */
    subscribers: number;
    /** What the newest subscriber asked of the publisher, unread by Orion. */
    request: Uint8Array;
    /** Called when the subscribers change. */
    ondemand: ((subscribers: number) => void) | null;
    /** @internal */
    constructor(orion: Orion, 
    /** @internal */
    handle: number);
    /** Publishes one sample of `field`, belonging to `time` in nanoseconds. */
    publish(field: number, time: bigint, payload: Uint8Array, othersDepend?: boolean): void;
}
/** A page's connection to a board. */
export declare class Orion {
    private readonly socket;
    /** The board's name. */
    node: string;
    /** The board's protocol level, from its welcome: 0 from a board too old to say. */
    level: number;
    /** Called once when the connection ends, for whatever reason. */
    onclose: (() => void) | null;
    private seq;
    private nextCall;
    private heartbeat;
    private reply;
    private lastHeard;
    /** The board's idle time, from its welcome. */
    private idleMs;
    /** Ended for being silent too long. */
    private silent;
    /** Requests waiting for the frame that answers them, by their sequence number. */
    private readonly waiting;
    private readonly subscriptions;
    /** Subscriptions not yet given a handle, by the sequence number of their request. */
    private readonly asked;
    private readonly publishers;
    private readonly runs;
    /** The declaration that came just before the `Opened` it belongs to. */
    private declared;
    private constructor();
    /**
     * Connects to the comm core at `url` as the program `name`, and says hello. Nobody answering
     * is not an answer: this keeps trying, every `CONNECT_AGAIN_MS`, until the comm core welcomes
     * the page or turns it away (`TurnedAway`, rejected at once), so a page may open before the
     * board is up. `keepTrying`, if given, is told how many tries have failed before each wait,
     * and stops the trying by returning false: the last failure is then the rejection.
     */
    static connect(url: string, name: string, keepTrying?: (failures: number) => boolean): Promise<Orion>;
    /**
     * One try at connecting: nothing answering is the rejection. For a page that says so to a
     * person, not for one that needs the board.
     */
    static connectOnce(url: string, name: string): Promise<Orion>;
    /** Ends the connection. */
    close(): void;
    /** Milliseconds since anything at all, a ping's answer included, came from the board. */
    silentFor(): number;
    /**
     * How every wait for an answer begun from now on is bounded, until this is called again.
     * Set it back after a request that needed a longer ceiling.
     */
    setReply(reply: Reply): void;
    /**
     * Subscribes to `topic`, or to `node/topic` for another board's. `onsample` is given each
     * sample as it arrives. Resolves when the board has taken the subscription; the topic
     * may not have been declared yet, and `status` and `onstatus` say when it is. `back` asks
     * for what was published before (`Back`); a board too old to send it is not asked, and the
     * promise is rejected with `TooOld`.
     */
    subscribe(topic: string, onsample: (sample: Sample) => void, back?: Back): Promise<Subscription>;
    /** @internal */
    unsubscribe(subscription: Subscription): void;
    /** Declares a topic this page publishes. */
    declare(declaration: {
        name: string;
        fields: Field[];
        history?: number;
        expiryMs?: number;
        maxPayload: number;
    }): Promise<Publisher>;
    /**
     * The board's host name, changing nothing. A board too old to say is not asked: the
     * promise is rejected with `TooOld`.
     */
    hostName(): Promise<HostNameNow>;
    /**
     * Gives the board the host name `name`, one DNS label taken as lowercase, or the one it had
     * from its image for `null` or "". Rejected with `Refused` for a name that is not one label,
     * or without the grant `name.set`; with `TooOld` by a board too old to take it, not asked.
     */
    setHostName(name: string | null): Promise<HostNameNow>;
    private named;
    /** @internal */
    sample(handle: number, field: number, time: bigint, payload: Uint8Array, othersDepend: boolean): void;
    /**
     * Runs an action and resolves with how it ended. `onprogress` is told how it is doing
     * meanwhile. Rejects with `Refused` if the board would not run it.
     */
    run(action: Action, onprogress?: (progress: Progress) => void): Promise<Result>;
    /**
     * The run a frame is about: by the handle it names, else by its number. A run whose handle
     * is known is never matched by number.
     */
    private about;
    private send;
    private request;
    /** Rejects a wait with `TimedOut` at the ceiling, if there is one and it still waits. */
    private ceiling;
    private answered;
    private receive;
    private status;
    private closed;
}
