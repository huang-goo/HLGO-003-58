/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.operators;


import com.amazonaws.services.kinesisanalytics.StreamingJob;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.JsonElement;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Type;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

@SuppressWarnings("serial")
public class AnomalyJsonToTimestreamPayloadFn extends RichMapFunction<String, List<TimestreamPoint>> {
	protected final ParameterTool parameter;
	private final Logger logger = LoggerFactory.getLogger(getClass());

	private static final Gson GSON = new Gson();
	private static final Type MAP_TYPE = new TypeToken<HashMap<String, JsonElement>>() {}.getType();

	public AnomalyJsonToTimestreamPayloadFn(ParameterTool parameter) {
    	this.parameter = parameter;
    }

	StreamingJob overallAnomalyRunner1;
	StreamingJob overallAnomalyRunner2;
	StreamingJob overallAnomalyRunner3;

	private EnumMap<measureTypes, Set<String>> groupSets;
	private HashMap<String, Object> parsedMap;
	private HashMap<String, String> analyzedMeasures1;
	private HashMap<String, String> analyzedMeasures2;
	private HashMap<String, String> analyzedMeasures3;
	private HashMap<String, String> timestreamMeasures;
	private double[] measureDoubleValues1;
	private double[] measureDoubleValues2;
	private double[] measureDoubleValues3;
	private ArrayList<TimestreamPoint> resultBuffer;
	private HashMap<String, String> sharedDimensions;

	@Override
	public void open(Configuration parameters) throws Exception {
		overallAnomalyRunner1 = new StreamingJob(parameter);
		overallAnomalyRunner2 = new StreamingJob(parameter);
		overallAnomalyRunner3 = new StreamingJob(parameter);

		groupSets = new EnumMap<>(measureTypes.class);
		for (measureTypes mt : measureTypes.values()) {
			groupSets.put(mt, new HashSet<>(tepMeasureVariables(mt)));
		}

		parsedMap = new HashMap<>();
		analyzedMeasures1 = new HashMap<>();
		analyzedMeasures2 = new HashMap<>();
		analyzedMeasures3 = new HashMap<>();
		timestreamMeasures = new HashMap<>();
		resultBuffer = new ArrayList<>();
		sharedDimensions = new HashMap<>(2);
		sharedDimensions.put("factory", "test-factory-1");

		super.open(parameters);
	}

	private static enum measureTypes {
		CONTINUOUS,
		SAMPLED_REACTOR_FEED_STREAM6,
		SAMPLED_PURGE_GAS_ANALYSIS_STREAM9,
		SAMPLED_PRODUCT_ANALYSIS_STREAM11,
		CONTINUOUS_REACTOR_FEED_STREAM6,
		CONTINUOUS_PURGE_GAS_STREAM9,
		CONTINUOUS_PRODUCT_ANALYSIS_STREAM11
		;
	}

	public static ArrayList<String> tepMeasureVariables(measureTypes val) {
		ArrayList<String> cont_process_measurements = new ArrayList<String>();
		ArrayList<String> reactor_feed_analysis_stream6 = new ArrayList<String>();
		ArrayList<String> purge_gas_analysis_stream9 = new ArrayList<String>();
		ArrayList<String> product_analysis_stream11 = new ArrayList<String>();
		ArrayList<String> cont_reactor_feed_analysis_stream6 = new ArrayList<String>();
		ArrayList<String> cont_purge_gas_analysis_stream9 = new ArrayList<String>();
		ArrayList<String> cont_product_analysis_stream11 = new ArrayList<String>();
		for (int i = 1; i <= 41; i++) {
			if (i <= 22)
				cont_process_measurements.add("xmeas_" + i);
			if (i >= 23 && i <= 28)
				reactor_feed_analysis_stream6.add("xmeas_" + i);
			if (i >= 29 && i <= 36)
				purge_gas_analysis_stream9.add("xmeas_" + i);
			if (i >= 37 && i <= 41)
				product_analysis_stream11.add("xmeas_" + i);
			if (i >= 6 && i <= 9)
				cont_reactor_feed_analysis_stream6.add("xmeas_" + i);
			if (i >= 10 && i <= 13)
				cont_purge_gas_analysis_stream9.add("xmeas_" + i);
			if (i >= 15 && i <= 19)
				cont_product_analysis_stream11.add("xmeas_" + i);
		}
		switch (val) {
		case CONTINUOUS:
			return cont_process_measurements;
		case SAMPLED_REACTOR_FEED_STREAM6:
			return reactor_feed_analysis_stream6;
		case SAMPLED_PURGE_GAS_ANALYSIS_STREAM9:
			return purge_gas_analysis_stream9;
		case SAMPLED_PRODUCT_ANALYSIS_STREAM11:
			return product_analysis_stream11;
		case CONTINUOUS_REACTOR_FEED_STREAM6:
			return cont_reactor_feed_analysis_stream6;
		case CONTINUOUS_PURGE_GAS_STREAM9:
			return cont_purge_gas_analysis_stream9;
		case CONTINUOUS_PRODUCT_ANALYSIS_STREAM11:
			return cont_product_analysis_stream11;
		default:
			break;
		}
		return null;
	}

	private void fillDoubleArray(Map<String, String> source, double[] target) {
		int i = 0;
		for (String value : source.values()) {
			target[i++] = Double.parseDouble(value);
		}
	}

	private double[] ensureArray(double[] arr, int size) {
		if (arr == null || arr.length != size) {
			return new double[size];
		}
		return arr;
	}

	@Override
	public List<TimestreamPoint> map(String jsonString) {
			parsedMap.clear();
			@SuppressWarnings("unchecked")
			HashMap<String, Object> deserialized = (HashMap<String, Object>) GSON.fromJson(jsonString, MAP_TYPE);
			parsedMap.putAll(deserialized);

			analyzedMeasures1.clear();
			analyzedMeasures2.clear();
			analyzedMeasures3.clear();
			timestreamMeasures.clear();

			Set<String> group1 = groupSets.get(measureTypes.CONTINUOUS_REACTOR_FEED_STREAM6);
			Set<String> group2 = groupSets.get(measureTypes.CONTINUOUS_PURGE_GAS_STREAM9);
			Set<String> group3 = groupSets.get(measureTypes.CONTINUOUS_PRODUCT_ANALYSIS_STREAM11);

			for (Map.Entry<String, Object> entry : parsedMap.entrySet()) {
				String key = entry.getKey();
				String value = entry.getValue().toString();
				if (group1.contains(key)) {
					analyzedMeasures1.put(key, value);
				} else if (group2.contains(key)) {
					analyzedMeasures2.put(key, value);
				} else if (group3.contains(key)) {
					analyzedMeasures3.put(key, value);
				} else {
					timestreamMeasures.put(key, value);
				}
			}

			long currentTime = Instant.now().toEpochMilli();

			measureDoubleValues1 = ensureArray(measureDoubleValues1, analyzedMeasures1.size());
			fillDoubleArray(analyzedMeasures1, measureDoubleValues1);
			List<String> anomalyScore1 = overallAnomalyRunner1.run(measureDoubleValues1);
			timestreamMeasures.put("anomaly_score_stream6", anomalyScore1.get(0));
			timestreamMeasures.putAll(analyzedMeasures1);

			measureDoubleValues2 = ensureArray(measureDoubleValues2, analyzedMeasures2.size());
			fillDoubleArray(analyzedMeasures2, measureDoubleValues2);
			List<String> anomalyScore2 = overallAnomalyRunner2.run(measureDoubleValues2);
			timestreamMeasures.put("anomaly_score_stream9", anomalyScore2.get(0));
			timestreamMeasures.putAll(analyzedMeasures2);

			measureDoubleValues3 = ensureArray(measureDoubleValues3, analyzedMeasures3.size());
			fillDoubleArray(analyzedMeasures3, measureDoubleValues3);
			List<String> anomalyScore3 = overallAnomalyRunner3.run(measureDoubleValues3);
			timestreamMeasures.put("anomaly_score_stream_11", anomalyScore3.get(0));
			timestreamMeasures.putAll(analyzedMeasures3);

			resultBuffer.clear();
			for (Map.Entry<String, String> measure : timestreamMeasures.entrySet()) {
				TimestreamPoint point = new TimestreamPoint();
				point.setTime(currentTime);
				point.setTimeUnit("MILLISECONDS");
				point.setDimensionsReference(sharedDimensions);
				point.setMeasureName(measure.getKey());
				point.setMeasureValue(measure.getValue());
				point.setMeasureValueType(MeasureValueType.DOUBLE);
				resultBuffer.add(point);
			}

			return resultBuffer;
	}
}