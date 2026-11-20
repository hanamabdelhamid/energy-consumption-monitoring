# Energy reading data contract — Version 1.0

Each message is one measurement from one appliance or renewable-energy source for a defined interval.

| Field | Type | Required | Meaning |
|---|---|---:|---|
| `schema_version` | String | Yes | Data contract version (`1.0`) |
| `reading_id` | String | Yes | Unique identifier for this measurement |
| `timestamp` | ISO 8601 DateTime (UTC) | Yes | End time of the represented measurement interval |
| `device_id` | String | Yes | Stable identifier for the appliance/source |
| `device_type` | String | Yes | Examples: `air_conditioner`, `refrigerator`, `tv`, `lights`, `computer`, `solar_panel` |
| `location` | String | Yes | Device location, e.g. `HOME_01/Living Room` |
| `flow_type` | String | Yes | `consumption` or `generation` |
| `power_w` | Number | Yes | Average power during the interval, in watts |
| `voltage_v` | Number | Yes | Voltage in volts |
| `current_a` | Number or null | No | Current in amperes, when known |
| `interval_seconds` | Integer | Yes | Duration represented by this reading |
| `energy_kwh` | Number | Yes | Energy consumed/generated during the interval, in kWh |

For constant/average power over the interval:

`energy_kwh = power_w * interval_seconds / 3,600,000`

The timestamp is the interval end time. `flow_type=consumption` is used for appliances; `flow_type=generation` is used for sources such as solar panels. This is a simulated dataset, so the producer's values are illustrative, not real meter measurements.
