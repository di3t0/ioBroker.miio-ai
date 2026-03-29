"use strict";

/*
 * Created with @iobroker/create-adapter v1.9.0
 */

// The adapter-core module gives you access to the core ioBroker functions
// you need to create an adapter
const utils = require("@iobroker/adapter-core");
const Controller = require("./lib/miio");

// Load your modules here, e.g.:
// const fs = require("fs");

/**
 * @class
 */
class MiioAi extends utils.Adapter {

    /**
     * @param {Partial<ioBroker.AdapterOptions>} [options={}]
     */
    constructor(options) {
        super({
            ...options,
            name: "miio-ai",
        });
        this.on("ready", this.onReady.bind(this));
        this.on("stateChange", this.onStateChange.bind(this));
        this.on("unload", this.onUnload.bind(this));

        /**
         * Save latest miio adapter objects.
         * @type {AdapterMiio.Objects}
         */
        this.miioObjects = {};
        /**
         * Save objects that updated before created.
         * @type {AdapterMiio.States}
         */
        this.delayed = {};
        /**
         * Save objects that needed to register.
         * @type {ioBroker.Object[]}
         */
        this.tasks = [];
        /**
         * miio Controller
         * @type {AdapterMiio.Controller | null | undefined}
         */
        this.miioController = null;
        /** @type {NodeJS.Timeout | null} */
        this.restartTimer = null;
        this._registeredProcessHandlers = false;
    }

    /**
     * Is called when databases are connected and adapter received configuration.
     */
    async onReady() {
        this.registerProcessHandlers();
        try {
            await this.miioAdapterInit();
        } catch (e) {
            this.log.error(`Adapter initialization failed: ${e && e.stack ? e.stack : e}`);
            this.scheduleControllerRestart("initialization failure", 30000);
        }
    }

    /**
     * Is called when adapter shuts down - callback has to be called under any circumstances!
     * @param {() => void} callback
     */
    onUnload(callback) {
        try {
            this.miioAdapterStop();
        } catch (e) {
            this.log.error(`Adapter unload failed: ${e && e.stack ? e.stack : e}`);
        }
        callback && callback();
    }

    /**
     * Is called if a subscribed state changes
     * @param {string} id
     * @param {ioBroker.State | null | undefined} val
     */
    onStateChange(id, val) {
        if (!id || !val || val.ack) {
            return;
        }
        if (!this.miioObjects[id]) {
            this.log.warn(`Unknown ID: ${id}`);
            return;
        }
        if (this.miioController) {
            const channelEnd = id.lastIndexOf(".");
            const channelId = id.substring(0, channelEnd);
            const state = id.substring(channelEnd + 1);

            if (this.miioObjects[channelId] && this.miioObjects[channelId].native) {
                val = val.val;
                this.log.silly(`onStateChange. state=${state} val=${JSON.stringify(val)}`);
                this.miioController.setState(this.miioObjects[channelId].native.id, state, val)
                    .catch(e => this.log.warn(`setState failed for ${id}: ${e && e.message ? e.message : e}`));
            }
        } else {
            this.log.warn(`no miio controller`);
        }
    }

    /**
     * Is called to set adapter connection status
     * @param {boolean} conn
     */
    setConnected(conn) {
        this.setState("info.connection", conn, true);
    }

    /**
     */
    getObjectIDPrefix() {
        return this.namespace + ".devices";
    }

    /**
     */
    getSelfObjectIDPrefix() {
        return "devices";
    }

    /**
     * @param {string} id
     */
    generateChannelID(id) {
        return this.getObjectIDPrefix() + "." + id;
    }

    /**
     * 
     * @param {string} id 
     */
    generateSelfChannelID(id) {
        return this.getSelfObjectIDPrefix() + "." + id;
    }

    /**
     * Is called to find exist miio objects
     * @param {() => void} callback
     */
    readObjects(callback) {
        this.getForeignObjects(this.getObjectIDPrefix() + ".*", (err, list) => {
            if (err) {
                this.log.warn(`Could not read existing objects: ${err}`);
            }
            this.subscribeStates("devices.*");
            this.miioObjects = list || {};
            callback && callback();
        });
    }

    /**
     * @param {string} id
     * @param {string} state
     * @param {any} val
     */
    miioAdapterUpdateState(id, state, val) {
        if (this.miioObjects[this.namespace + "." + id] ||
            this.miioObjects[this.namespace + "." + id + "." + state]) {
            //TODO: what if only id exist?
            this.setState(id + "." + state, val, true);
        } else {
            this.delayed[id + "." + state] = val;
        }
    }

    registerProcessHandlers() {
        if (this._registeredProcessHandlers) {
            return;
        }
        this._registeredProcessHandlers = true;

        process.on("unhandledRejection", reason => {
            this.log.error(`Unhandled rejection: ${reason && reason.stack ? reason.stack : reason}`);
        });
        process.on("uncaughtException", err => {
            this.log.error(`Uncaught exception: ${err && err.stack ? err.stack : err}`);
        });
    }

    scheduleControllerRestart(reason, delayMs = 15000) {
        if (this.restartTimer) {
            return;
        }
        this.log.warn(`Controller restart scheduled in ${delayMs} ms (${reason}).`);
        this.restartTimer = setTimeout(() => {
            this.restartTimer = null;
            this.miioAdapterStop();
            this.miioAdapterInit().catch(e => {
                this.log.error(`Controller restart failed: ${e && e.stack ? e.stack : e}`);
                this.scheduleControllerRestart("restart failure", Math.min(delayMs * 2, 300000));
            });
        }, delayMs);
    }


    /**
     * @param {Miio} instant
     */
    miioAdapterSyncObjects(instant) {
        // This obj is obj with new value
        const obj = instant.tasks.shift();
        if (obj === undefined) {
            return;
        }

        instant.getObject(obj._id,
            (err, oObj) => {
                if (!oObj) {
                    //No obj._id data stored in database. Just set this obj
                    instant.miioObjects[instant.namespace + "." + obj._id] = obj;
                    instant.setObject(obj._id, obj, () => {
                        if (instant.delayed[obj._id] !== undefined) {
                            instant.setState(obj._id, instant.delayed[obj._id], true, () => {
                                delete instant.delayed[obj._id];
                                setImmediate(instant.miioAdapterSyncObjects, instant);
                            });
                        } else {
                            setImmediate(instant.miioAdapterSyncObjects, instant);
                        }
                    });
                } else {
                    //Database contains obj._id object. Check whether update is needed.
                    let changed = false;
                    for (const a in obj.common) {
                        if (obj.common.hasOwnProperty(a) &&
                            a !== "name" &&
                            a !== "icon" &&
                            oObj.common[a] !== obj.common[a]) {
                            // object value need update.
                            changed = true;
                            oObj.common[a] = obj.common[a];
                        }
                    }
                    if (JSON.stringify(obj.native) !== JSON.stringify(oObj.native)) {
                        changed = true;
                        oObj.native = obj.native;
                    }
                    // The newest data is saved in oObj.
                    instant.miioObjects[instant.namespace + "." + obj._id] = oObj;
                    if (changed) {
                        instant.extendObject(oObj._id, oObj, () => {
                            if (instant.delayed[oObj._id] !== undefined) {
                                instant.setState(oObj._id, instant.delayed[oObj._id], true, () => {
                                    delete instant.delayed[oObj._id];
                                    setImmediate(instant.miioAdapterSyncObjects, instant);
                                });
                            } else {
                                setImmediate(instant.miioAdapterSyncObjects, instant);
                            }
                        });
                    } else {
                        if (instant.delayed[oObj._id] !== undefined) {
                            instant.setState(oObj._id, instant.delayed[oObj._id], true, () => {
                                delete instant.delayed[oObj._id];
                                setImmediate(instant.miioAdapterSyncObjects, instant);
                            });
                        } else {
                            setImmediate(instant.miioAdapterSyncObjects, instant);
                        }
                    }
                }
            });
    }

    /**
     * 
     * @param {AdapterMiio.ControllerDevice} dev
     */
    miioAdapterCreateDevice(dev) {
        const id = this.generateSelfChannelID(dev.miioInfo.id);
        const isInitTasks = !this.tasks.length;
        const states =  dev.device.states;

        for (const state in states) {
            if (!states.hasOwnProperty(state)) continue;
            this.log.info(`Create state object ${id}.${state}`);
            this.tasks.push({
                _id: `${id}.${state}`,
                common: states[state],
                type: "state",
                native: {}
            });
        }

        this.tasks.push({
            _id: id,
            common: {
                name: dev.configData.name || dev.miioInfo.model,
                icon: `/icons/${dev.miioInfo.model}.png`
            },
            type: "channel",
            native: {
                id: dev.miioInfo.id,
                model: dev.miioInfo.model
            }
        });

        isInitTasks && this.miioAdapterSyncObjects(this);
    }

    /**
     * 
     * @param {AdapterMiio.ControllerDevice} dev
     */
    miioAdapterDeleteDevice(dev) {
        const id = this.generateSelfChannelID(dev.miioInfo.id);
        const states =  dev.device.states;

        for (const state in states) {
            if (!states.hasOwnProperty(state)) continue;
            this.log.info(`Delete state object ${id}.${state}`);
            delete this.miioObjects[this.namespace + `.${id}.${state}`];
            this.delObject(`${id}.${state}`);
        }
        delete this.miioObjects[this.namespace + `.${id}`];
        this.delObject(`${id}`);
    }

    /**
     */
    miioAdapterStop() {
        if (this.restartTimer) {
            clearTimeout(this.restartTimer);
            this.restartTimer = null;
        }
        this.setConnected(false);
        if (this.miioController) {
            try {
                this.miioController.stop();
            } catch (e) {
                this.log.error(`adapter stop failed. ${e && e.stack ? e.stack : e}`);
            } finally {
                this.miioController = null;
            }
        }
    }

    /**
     */
    async miioAdapterInit() {
        return new Promise(resolve => {
            this.readObjects(() => {
                this.setConnected(false);
                if (!this.config ||
                    !this.config.devices ||
                    ("[]" === JSON.stringify(this.config.devices))) {
                    if (!this.config.autoDiscover) {
                        this.log.error("No device defined and discover is also disabled.");
                    }
                }
                this.miioController = new Controller({
                    devicesDefined: Array.isArray(this.config.devices) ? this.config.devices : [],
                    autoDiscover: !!this.config.autoDiscover,
                    autoDiscoverTimeout: parseInt(this.config.autoDiscoverTimeout || "30", 10)
                });

                this.miioController.on("info", /** @param {string} msg */ msg => this.log.info(msg));
                this.miioController.on("warning", /** @param {string} msg */ msg => this.log.warn(msg));
                this.miioController.on("error", /** @param {string} msg */ msg => {
                    this.log.error(msg);
                    this.scheduleControllerRestart("controller error", 30000);
                });
                // New device need add to adapter.
                this.miioController.on("device", (/** @param {AdapterMiio.ControllerDevice} dev */ dev, /** @param {string} opt */ opt) => {
                    if (opt === "add") {
                        if (!this.miioObjects[this.generateChannelID(dev.miioInfo.id)]) {
                            this.log.info(`New device: ${dev.miioInfo.model}. ID ${dev.miioInfo.id}`);
                            this.miioAdapterCreateDevice(dev);
                        } else {
                            this.log.info(`Known device: ${dev.miioInfo.model} ${dev.miioInfo.id}`);
                        }
                    } else if (opt === "delete") {
                        if (this.miioObjects[this.generateChannelID(dev.miioInfo.id)]) {
                            this.miioAdapterDeleteDevice(dev);
                            this.log.info(`Delete device: ${dev.miioInfo.model}. ID ${dev.miioInfo.id}`);
                        } else {
                            this.log.info(`Want to delete a non-registered device: ${dev.miioInfo.model}. ID ${dev.miioInfo.id}`);
                        }
                    } else {
                        this.log.warn(`Unsupported device event operation "${opt}".`);
                    }
                });
                this.miioController.on("data",
                    /**
                     * @param {string} id
                     * @param {string} state
                     * @param {any} val
                     */
                    (id, state, val) => {
                        try {
                            this.miioAdapterUpdateState(this.generateSelfChannelID(id), state, val);
                        } catch (e) {
                            this.log.warn(`State update failed for ${id}.${state}: ${e && e.message ? e.message : e}`);
                        }
                    }
                );
                try {
                    this.miioController.listen();
                    this.setConnected(true);
                } catch (e) {
                    this.log.error(`Controller listen failed: ${e && e.stack ? e.stack : e}`);
                    this.scheduleControllerRestart("listen failure", 30000);
                }
                resolve();
            });
        });
    }
}

// @ts-ignore parent is not declared in core, can be ignored
if (module.parent) {
    // Export the constructor in compact mode
    /**
     * @param {Partial<ioBroker.AdapterOptions>} [options={}]
     */
    module.exports = (options) => new MiioAi(options);
} else {
    // otherwise start the instance directly
    new MiioAi();
}