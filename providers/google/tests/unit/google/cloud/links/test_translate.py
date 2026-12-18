#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Tests for Google Cloud Translate links.

Expected URLs are fully hard-coded: the path and query parts are never derived from the
constants under test, so a broken or hand-edited ``format_str`` always fails the test.
"""

from __future__ import annotations

from unittest import mock

from airflow.providers.google.cloud.links.base import BASE_LINK
from airflow.providers.google.cloud.links.translate import (
    TranslateResultByOutputConfigLink,
    TranslateTextBatchLink,
    TranslationDatasetListLink,
    TranslationDatasetsListLink,
    TranslationGlossariesListLink,
    TranslationLegacyDatasetLink,
    TranslationLegacyModelLink,
    TranslationLegacyModelPredictLink,
    TranslationLegacyModelTrainLink,
    TranslationModelLink,
    TranslationModelsListLink,
    TranslationNativeDatasetLink,
)

TEST_PROJECT_ID = "test-project"
TEST_DATASET_ID = "test-dataset"
TEST_MODEL_ID = "test-model"
TEST_LOCATION = "europe-west1"
TEST_OUTPUT_URI_PREFIX = "test-bucket/test-results/run-1"


class TestTranslationLegacyDatasetLink:
    def test_get_link(self) -> None:
        result = TranslationLegacyDatasetLink()._format_link(
            location=TEST_LOCATION, dataset_id=TEST_DATASET_ID, project_id=TEST_PROJECT_ID
        )
        assert result == (
            BASE_LINK
            + "/translation/locations/europe-west1/datasets/test-dataset/sentences?project=test-project"
        )


class TestTranslationDatasetListLink:
    def test_get_link(self) -> None:
        result = TranslationDatasetListLink()._format_link(project_id=TEST_PROJECT_ID)
        assert result == BASE_LINK + "/translation/datasets?project=test-project"


class TestTranslationLegacyModelLink:
    def test_get_link(self) -> None:
        result = TranslationLegacyModelLink()._format_link(
            location=TEST_LOCATION,
            dataset_id=TEST_DATASET_ID,
            model_id=TEST_MODEL_ID,
            project_id=TEST_PROJECT_ID,
        )
        assert result == (
            BASE_LINK
            + "/translation/locations/europe-west1/datasets/test-dataset/"
            + "evaluate;modelId=test-model?project=test-project"
        )


class TestTranslationLegacyModelTrainLink:
    def test_get_link(self) -> None:
        result = TranslationLegacyModelTrainLink()._format_link(
            location=TEST_LOCATION, dataset_id=TEST_DATASET_ID, project_id=TEST_PROJECT_ID
        )
        assert result == (
            BASE_LINK + "/translation/locations/europe-west1/datasets/test-dataset/train?project=test-project"
        )


class TestTranslationLegacyModelPredictLink:
    def test_get_link(self) -> None:
        result = TranslationLegacyModelPredictLink()._format_link(
            location=TEST_LOCATION,
            dataset_id=TEST_DATASET_ID,
            model_id=TEST_MODEL_ID,
            project_id=TEST_PROJECT_ID,
        )
        assert result == (
            BASE_LINK
            + "/translation/locations/europe-west1/datasets/test-dataset/"
            + "predict;modelId=test-model?project=test-project"
        )


class TestTranslationNativeDatasetLink:
    def test_get_link(self) -> None:
        result = TranslationNativeDatasetLink()._format_link(
            location=TEST_LOCATION, dataset_id=TEST_DATASET_ID, project_id=TEST_PROJECT_ID
        )
        assert result == (
            BASE_LINK
            + "/translation/locations/europe-west1/datasets/test-dataset/sentences?project=test-project"
        )


class TestTranslationDatasetsListLink:
    def test_get_link(self) -> None:
        result = TranslationDatasetsListLink()._format_link(project_id=TEST_PROJECT_ID)
        assert result == BASE_LINK + "/translation/datasets?project=test-project"


class TestTranslationModelLink:
    def test_get_link(self) -> None:
        result = TranslationModelLink()._format_link(
            location=TEST_LOCATION,
            dataset_id=TEST_DATASET_ID,
            model_id=TEST_MODEL_ID,
            project_id=TEST_PROJECT_ID,
        )
        assert result == (
            BASE_LINK
            + "/translation/locations/europe-west1/datasets/test-dataset/"
            + "evaluate;modelId=test-model?project=test-project"
        )


class TestTranslationModelsListLink:
    def test_get_link(self) -> None:
        result = TranslationModelsListLink()._format_link(project_id=TEST_PROJECT_ID)
        assert result == BASE_LINK + "/translation/models/list?project=test-project"


class TestTranslationGlossariesListLink:
    def test_get_link(self) -> None:
        result = TranslationGlossariesListLink()._format_link(project_id=TEST_PROJECT_ID)
        assert result == BASE_LINK + "/translation/hub/resources?project=test-project"


class TestTranslateTextBatchLink:
    def test_extract_output_uri_prefix_strips_gs_scheme(self) -> None:
        output_config = {"gcs_destination": {"output_uri_prefix": "gs://" + TEST_OUTPUT_URI_PREFIX}}
        assert TranslateTextBatchLink.extract_output_uri_prefix(output_config) == TEST_OUTPUT_URI_PREFIX

    def test_extract_output_uri_prefix_keeps_relative_prefix(self) -> None:
        long_prefix = {"gcs_destination": {"output_uri_prefix": TEST_OUTPUT_URI_PREFIX}}
        assert TranslateTextBatchLink.extract_output_uri_prefix(long_prefix) == TEST_OUTPUT_URI_PREFIX

    def test_get_link(self) -> None:
        result = TranslateTextBatchLink()._format_link(
            project_id=TEST_PROJECT_ID, output_uri_prefix=TEST_OUTPUT_URI_PREFIX
        )
        assert result == BASE_LINK + "/storage/browser/test-bucket/test-results/run-1?project=test-project"

    def test_persist(self) -> None:
        mock_context = mock.MagicMock()
        mock_context["ti"] = mock.MagicMock()
        mock_context["task"] = mock.MagicMock(spec=[])

        TranslateTextBatchLink.persist(
            context=mock_context,
            project_id=TEST_PROJECT_ID,
            output_config={"gcs_destination": {"output_uri_prefix": "gs://" + TEST_OUTPUT_URI_PREFIX}},
        )

        mock_context["ti"].xcom_push.assert_called_once_with(
            key="translate_text_batch",
            value={"project_id": TEST_PROJECT_ID, "output_uri_prefix": TEST_OUTPUT_URI_PREFIX},
        )


class TestTranslateResultByOutputConfigLink:
    def test_extract_output_uri_prefix(self) -> None:
        output_config = {"gcs_destination": {"output_uri_prefix": "gs://" + TEST_OUTPUT_URI_PREFIX}}
        assert (
            TranslateResultByOutputConfigLink.extract_output_uri_prefix(output_config)
            == TEST_OUTPUT_URI_PREFIX
        )

    def test_persist(self) -> None:
        mock_context = mock.MagicMock()
        mock_context["ti"] = mock.MagicMock()
        mock_context["task"] = mock.MagicMock(spec=[])

        TranslateResultByOutputConfigLink.persist(
            context=mock_context,
            project_id=TEST_PROJECT_ID,
            output_config={"gcs_destination": {"output_uri_prefix": "gs://" + TEST_OUTPUT_URI_PREFIX}},
        )

        mock_context["ti"].xcom_push.assert_called_once_with(
            key="translate_results_by_output_config",
            value={"project_id": TEST_PROJECT_ID, "output_uri_prefix": TEST_OUTPUT_URI_PREFIX},
        )

    def test_get_link(self) -> None:
        result = TranslateResultByOutputConfigLink()._format_link(
            project_id=TEST_PROJECT_ID, output_uri_prefix=TEST_OUTPUT_URI_PREFIX
        )
        assert result == BASE_LINK + "/storage/browser/test-bucket/test-results/run-1?project=test-project"
