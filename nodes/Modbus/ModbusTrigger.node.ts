import type {
	ITriggerFunctions,
	IDataObject,
	INodeType,
	INodeTypeDescription,
	ITriggerResponse,
} from 'n8n-workflow';
import { NodeOperationError } from 'n8n-workflow';
import { createClient, extractModbusData, type ModbusCredential } from './GenericFunctions';
import { TCPStream } from 'modbus-stream';
import { ModbusDataType } from './types';

// Using a static map for connection pooling.
// This survives reloads of the workflow, and n8n's internal mechanics.
// Key: string (e.g. "host:port"), Value: TCPStream client
let connections: Map<string, TCPStream> = new Map();
let pollers: Map<string, NodeJS.Timeout> = new Map();


export class ModbusTrigger implements INodeType {
	description: INodeTypeDescription = {
		displayName: 'MODBUS Trigger',
		name: 'modbusTrigger',
		icon: 'file:modbus.svg',
		group: ['trigger'],
		version: 1,
		description: 'Listens to MODBUS TCP events',
		eventTriggerDescription: '',
		defaults: {
			name: 'MODBUS Trigger',
		},
		triggerPanel: {
			header: '',
			executionsHelp: {
				inactive:
					"<b>While building your workflow</b>, click the 'listen' button, then trigger an MODBUS event. This will trigger an execution, which will show up in this editor.<br /> <br /><b>Once you're happy with your workflow</b>, <a data-key='activate'>activate</a> it. Then every time a change is detected, the workflow will execute. These executions will show up in the <a data-key='executions'>executions list</a>, but not in the editor.",
				active:
					"<b>While building your workflow</b>, click the 'listen' button, then trigger an MODBUS event. This will trigger an execution, which will show up in this editor.<br /> <br /><b>Your workflow will also execute automatically</b>, since it's activated. Every time a change is detected, this node will trigger an execution. These executions will show up in the <a data-key='executions'>executions list</a>, but not in the editor.",
			},
			activationHint:
				"Once you’ve finished building your workflow, <a data-key='activate'>activate</a> it to have it also listen continuously (you just won’t see those executions here).",
		},
		inputs: [],
		//@ts-ignore
		outputs: ['main'],
		credentials: [
			{
				name: 'modbusApi',
				required: true,
			},
		],
		properties: [
			{
				displayName: 'Memory Address',
				name: 'memoryAddress',
				type: 'number',
				default: 1,
				description: 'The memory address (register index) to read from',
			},
			{
				displayName: 'Unit-ID',
				name: 'unitId',
				type: 'number',
				default: 1,
				description: 'Unit-ID to address devices behind modbus-bridges',
			},
			{
				displayName: 'Data Type',
				name: 'dataType',
				type: 'options',
				options: [
					{
						name: 'Signed 16-Bit Integer',
						value: 'int16',
					},
					{
						name: 'Signed 32-Bit Integer',
						value: 'int32',
					},
					{
						name: 'Signed 64-Bit Big-Integer',
						value: 'int64',
					},
					{
						name: 'Unsigned 16-Bit Integer',
						value: 'uint16',
					},
					{
						name: 'Unsigned 32-Bit Integer',
						value: 'uint32',
					},
					{
						name: 'Unsigned 64-Bit Big-Integer',
						value: 'uint64',
					},
				],
				default: 'int16',
				noDataExpression: true,
			},
			{
				displayName: 'Quantity',
				name: 'quantity',
				type: 'number',
				default: 1,
				description: 'The number of data to read from the memory address',
			},
			{
				displayName: 'Polling',
				name: 'polling',
				type: 'number',
				default: 1000,
				description: 'The polling interval in milliseconds',
			},
			{
				displayName: 'Options',
				name: 'options',
				type: 'collection',
				placeholder: 'Add option',
				default: {},
				options: [],
			},
		],
	};

	async trigger(this: ITriggerFunctions): Promise<ITriggerResponse> {
		const credentials = await this.getCredentials<ModbusCredential>('modbusApi');
		const memoryAddress = this.getNodeParameter('memoryAddress') as number;
		const unitId = this.getNodeParameter('unitId', 1);
		const dataType = this.getNodeParameter('dataType', 'int16') as ModbusDataType;
		const quantity = this.getNodeParameter('quantity') as number;
		const polling = this.getNodeParameter('polling') as number;

		if (isNaN(memoryAddress)) {
			throw new NodeOperationError(this.getNode(), 'Memory address must be a valid number.');
		}

		const connectionIdentifier = `${credentials.host}:${credentials.port}`;

		const getClient = async (): Promise<TCPStream> => {
			let client = connections.get(connectionIdentifier);

			if (client && client.isOpen) {
				return client;
			}

			if (client) {
				// It exists but it's not open, ensure it's destroyed
				client.destroy();
			}

			client = await createClient(credentials);
			connections.set(connectionIdentifier, client);

			// Handle connection errors
			client.on('error', (err) => {
				this.emit([this.helpers.returnJsonArray([{ error: err.message }])]);
				client?.destroy(); // Use destroy to immediately kill the socket
				connections.delete(connectionIdentifier);
			});

			return client;
		};


		const startPolling = async () => {
			// If a poller for this connection already exists, clear it before starting a new one.
			if (pollers.has(connectionIdentifier)) {
				clearInterval(pollers.get(connectionIdentifier)!);
				pollers.delete(connectionIdentifier);
			}

			let previousData: Buffer[] | undefined;
			const compareBuffers = (buf1?: Buffer[], buf2?: Buffer[]) => {
				if (!buf1 || !buf2 || buf1.length !== buf2.length) return false;
				return buf1.every((b, i) => b.equals(buf2[i]));
			};


			const poller = setInterval(async () => {
				try {
					const client = await getClient();
					client.readHoldingRegisters(
						{ address: memoryAddress, quantity, extra: { unitId } },
						(err, data) => {
							if (err) {
								// On error, we assume the connection is dead.
								// The 'error' event on the client will handle cleanup.
								this.emit([this.helpers.returnJsonArray([{ error: err.message }])]);
								client.destroy();
								connections.delete(connectionIdentifier);
								if (pollers.has(connectionIdentifier)) {
									clearInterval(pollers.get(connectionIdentifier)!);
									pollers.delete(connectionIdentifier);
								}
								return;
							}

							if (!compareBuffers(previousData, data?.response.data)) {
								previousData = data?.response.data;
								const returnData: IDataObject = {
									data: previousData
										? extractModbusData(this.getNode(), previousData, dataType)
										: undefined,
								};
								this.emit([this.helpers.returnJsonArray([returnData])]);
							}
						},
					);
				} catch (error) {
					// This will catch errors from getClient (e.g. connection failed)
					if (error instanceof Error) {
						this.emit([this.helpers.returnJsonArray([{ error: error.message }])]);
					}
					// Stop polling on connection error
					if (pollers.has(connectionIdentifier)) {
						clearInterval(pollers.get(connectionIdentifier)!);
						pollers.delete(connectionIdentifier);
					}
				}
			}, polling);
			pollers.set(connectionIdentifier, poller);
		};

		if (this.getMode() === 'trigger') {
			await startPolling();
		}

		const closeFunction = async () => {
			const poller = pollers.get(connectionIdentifier);
			if (poller) {
				clearInterval(poller);
				pollers.delete(connectionIdentifier);
			}
			// Note: We do not close the connection here, to allow for reuse.
			// It will be closed on destroy.
		};

		const manualTriggerFunction = async () => {
			// Manual trigger should be a one-off, not a poll
			const client = await getClient();
			return new Promise<void>((resolve) => {
				client.readHoldingRegisters({ address: memoryAddress, quantity, extra: { unitId } }, (err, data) => {
					if (err) {
						this.emit([this.helpers.returnJsonArray([{ error: err.message }])]);
						client.destroy();
						connections.delete(connectionIdentifier);
						return resolve();
					}

					const returnData: IDataObject = {
						data: data?.response.data
							? extractModbusData(this.getNode(), data.response.data, dataType)
							: undefined,
					};
					this.emit([this.helpers.returnJsonArray([returnData])]);
					return resolve();
				});
			});
		};

		return {
			closeFunction,
			manualTriggerFunction,
		};
	}

	async destroy(this: ITriggerFunctions) {
		// This method is called when the node is deleted or the workflow is stopped.
		// We need to clean up all connections and pollers.
		pollers.forEach(poller => clearInterval(poller));
		pollers.clear();

		connections.forEach(client => {
			if (client && client.isOpen) {
				client.close(()=>{});
			}
		});
		connections.clear();
	}
}
