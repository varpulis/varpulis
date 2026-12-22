# Use Case: HVAC Building Supervision

## Overview

Smart building supervision with real-time monitoring, anomaly detection, and predictive maintenance for HVAC equipment.

## Business Context

A smart building equipped with IoT sensors to monitor:
- **Temperature** by zone (offices, server room, reception)
- **Humidity** by zone
- **HVAC equipment status** (AHU, air conditioning)
- **Energy consumption**

### Objectives

1. **Temperature anomaly detection** (overheating, under-cooling)
2. **Temperature/HVAC correlation** (is the equipment responding correctly?)
3. **Predictive maintenance** using threshold-based degradation detection
4. **Comfort scoring** by zone
5. **Energy optimization**

## Building Architecture

![Alpha Building HVAC layout](../images/examples/hvac-building-layout.svg)

## Alert Types

![HVAC alert types hierarchy](../images/examples/hvac-alert-types.svg)

## Degradation Detection

Degradation detection uses SASE+ temporal sequence patterns and threshold-based rules to detect progressive equipment degradation.

### Compressor Degradation Pattern

Temporal patterns detect progressive performance decline:

```varpulis
stream CompressorDegradation = HVACMetrics
    .partition_by(unit_id)
    .where(avg_pressure > 14.0 and avg_power > 3.0)
    .emit(
        alert_type: "COMPRESSOR_DEGRADATION",
        severity: "warning",
        unit_id: unit_id,
        zone: zone,
        recommendation: "Schedule preventive maintenance"
    )
```

## Health Score Calculation

Each HVAC unit gets a real-time health score (0-100):

```varpulis
health_score = 100
    - (if avg_power > 5.0 then 10 else 0)           # Power consumption penalty
    - (if pressure out of range then 15 else 0)     # Pressure penalty
    - (if refrigerant_temp > 50 then 20 else 0)     # Temperature penalty
    - (if runtime_hours > 5000 then 10 else 0)      # Age penalty
```

## Comfort Score

`ComfortIndex` joins the average temperature and the average humidity of each
zone, five minutes by five minutes:

```varpulis
stream ComfortIndex = join(ZoneTemperatures, ZoneHumidity)
    .on(ZoneTemperatures.zone == ZoneHumidity.zone)
    .window(1m)
    .emit(
        zone: ZoneTemperatures.zone,
        temperature: ZoneTemperatures.avg_temp,
        humidity: ZoneHumidity.avg_humidity,
        comfort_score: 100 - abs(ZoneTemperatures.avg_temp - 22) * 5 - abs(ZoneHumidity.avg_humidity - 50) * 0.5
    )
```

A zone at 22 degrees and 50 % of humidity scores 100. Its temperature and its
humidity match when their five minutes end at most a minute apart.

## Example Output

```json
{
  "alert_type": "COMPRESSOR_DEGRADATION",
  "severity": "warning",
  "unit_id": "ahu_01",
  "zone": "server_room",
  "confidence": 0.75,
  "avg_pressure": 15.0,
  "avg_power": 3.5,
  "recommendation": "Schedule preventive maintenance - compressor showing signs of wear",
  "reason": "Progressive decline in compressor pressure with increasing power consumption",
  "event_type": "CompressorDegradation",
  "timestamp": "1970-01-01T00:19:59.999999999Z"
}
```

## Running the Example

```bash
# Check syntax
varpulis check examples/hvac_demo.vpl

# Run over the shipped events
varpulis simulate -p examples/hvac_demo.vpl -e examples/hvac_demo.evt

# On a bus, the program is a Vejas detect unit: put it under detects/
```

The events are 20 minutes of three zones and one unit. Their header lists the
28 results they give: 12 comfort scores, and 8 alerts that `AllAlerts` gives
again.

## See Also

- [Financial Markets Example](financial-markets.md)
- [VPL Syntax](../language/syntax.md)
