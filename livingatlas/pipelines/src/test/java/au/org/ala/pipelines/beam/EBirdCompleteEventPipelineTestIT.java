package au.org.ala.pipelines.beam;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import au.org.ala.pipelines.options.*;
import au.org.ala.sampling.LayerCrawler;
import au.org.ala.util.ElasticUtils;
import au.org.ala.util.IntegrationTestUtils;
import au.org.ala.util.SolrUtils;
import au.org.ala.utils.ValidationUtils;
import java.io.File;
import org.apache.commons.io.FileUtils;
import org.gbif.pipelines.common.beam.options.PipelinesOptionsFactory;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.Timeout;

/**
 * Complete pipeline tests that start with DwCAs and finish with the SOLR index. Includes all
 * current steps in processing.
 */
public class EBirdCompleteEventPipelineTestIT {

  @ClassRule public static IntegrationTestUtils itUtils = IntegrationTestUtils.getInstance();
  public static final String INDEX_NAME = "ebird_complete_event_it";

  // Safety net to prevent indefinite hangs in CI
  @Rule public final Timeout globalTimeout = new Timeout(10, MINUTES);

  /** Tests for SOLR index creation. */
  @Test
  public void testIngestPipeline() throws Exception {

    // clear up previous test runs
    FileUtils.deleteQuietly(new File("/tmp/la-pipelines-test/complete-event-pipeline-ebird"));

    String absolutePath = new File("src/test/resources").getAbsolutePath();

    // clear SOLR index
    SolrUtils.setupIndex(INDEX_NAME);

    // Step 1: load a dataset and verify all records have a UUID associated
    loadTestDataset("dr2009", absolutePath + "/complete-event-pipeline/dr2009");

    // reload
    SolrUtils.reloadSolrIndex(INDEX_NAME);

    // wait for autocommit
    ElasticUtils.refreshIndex(INDEX_NAME);

    System.out.println("Index.");
    //
    //    long eventCount = ElasticUtils.getRecordCount(INDEX_NAME, "type", "event");
    //    assertEquals(5, eventCount);
    //
    //    long occurrencesCount = ElasticUtils.getRecordCount(INDEX_NAME, "type", "occurrence");
    //    assertEquals(2, occurrencesCount);
    //
    //    // check inheritance of locationID for events and occurrences
    //    long eventLocationCount = ElasticUtils.getRecordCount(INDEX_NAME, "event.locationID",
    // "BMP7");
    //    assertEquals(4, eventLocationCount);
    //    long occLocationCount =
    //        ElasticUtils.getRecordCount(INDEX_NAME, "occurrence.locationID", "BMP7");
    //    assertEquals(2, occLocationCount);
    //
    //    // check decimalLatitude inheritance
    //    long eventLatCount = ElasticUtils.getRecordCount(INDEX_NAME, "event.decimalLatitude",
    // "-36.1");
    //    assertEquals(4, eventLatCount);
    //    long occLatCount =
    //        ElasticUtils.getRecordCount(INDEX_NAME, "occurrence.decimalLatitude", "-36.1");
    //    assertEquals(2, occLatCount);
    //
    //    // check temporal inheritance
    //    long eventTempCount = ElasticUtils.getRecordCount(INDEX_NAME, "event.year", "2001");
    //    assertEquals(4, eventTempCount);
    //    long occTempCount = ElasticUtils.getRecordCount(INDEX_NAME, "occurrence.year", "2001");
    //    assertEquals(2, occTempCount);
    //
    //    // check stateProvince inheritance
    //    long eventStateCount = ElasticUtils.getRecordCount(INDEX_NAME, "event.locationID",
    // "BMP7");
    //    assertEquals(4, eventStateCount);
    //    long occStateCount = ElasticUtils.getRecordCount(INDEX_NAME, "occurrence.locationID",
    // "BMP7");
    //    assertEquals(2, occStateCount);
    //
    //    // check eventTypeHierarchy inheritance
    //    long eventSurveyCount =
    //        ElasticUtils.getRecordCount(INDEX_NAME, "event.eventTypeHierarchy", "Survey");
    //    assertEquals(5, eventSurveyCount);
    //    long occSurveyCount =
    //        ElasticUtils.getRecordCount(INDEX_NAME, "occurrence.eventTypeHierarchy", "Survey");
    //    assertEquals(2, occSurveyCount);
    //
    //    // check eventHierarchy inheritance
    //    long eventSurveyIDCount =
    //        ElasticUtils.getRecordCount(INDEX_NAME, "event.eventHierarchy", "event1");
    //    assertEquals(5, eventSurveyIDCount);
    //    long occSurveyIDCount =
    //        ElasticUtils.getRecordCount(INDEX_NAME, "occurrence.eventHierarchy", "event1");
    //    assertEquals(2, occSurveyIDCount);
    //
    //    // check total documents indexed
    //    long allCount = ElasticUtils.getRecordCount(INDEX_NAME);
    //    assertEquals(7, allCount);
  }

  public void loadTestDataset(String datasetID, String inputPath) throws Exception {

    DwcaToVerbatimPipelineOptions dwcaOptions =
        PipelinesOptionsFactory.create(
            DwcaToVerbatimPipelineOptions.class,
            new String[] {
              "--datasetId=" + datasetID,
              "--attempt=1",
              "--runner=DirectRunner",
              "--metaFileName=" + ValidationUtils.VERBATIM_METRICS,
              "--targetPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
              "--inputPath=" + inputPath
            });
    ALADwcaToVerbatimPipeline.run(dwcaOptions);

    // check validation - should be false as UUIDs not generated
    assertFalse(ValidationUtils.checkValidationFile(dwcaOptions).getValid());

    ALAInterpretationPipelineOptions interpretationOptions =
        PipelinesOptionsFactory.create(
            ALAInterpretationPipelineOptions.class,
            new String[] {
              "--datasetId=" + datasetID,
              "--attempt=1",
              "--runner=SparkRunner",
              "--interpretationTypes=ALL",
              "--metaFileName=" + ValidationUtils.INTERPRETATION_METRICS,
              "--targetPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
              "--inputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird/"
                  + datasetID
                  + "/1/verbatim/*.avro",
              "--properties=" + itUtils.getPropertiesFilePath(),
              "--useExtendedRecordId=true"
            });
    ALAVerbatimToInterpretedPipeline.run(interpretationOptions);

    // check validation - should be false as UUIDs not generated
    assertFalse(ValidationUtils.checkValidationFile(dwcaOptions).getValid());

    UUIDPipelineOptions uuidOptions =
        PipelinesOptionsFactory.create(
            UUIDPipelineOptions.class,
            new String[] {
              "--datasetId=" + datasetID,
              "--attempt=1",
              "--runner=DirectRunner",
              "--metaFileName=" + ValidationUtils.UUID_METRICS,
              "--targetPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
              "--inputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
              "--properties=" + itUtils.getPropertiesFilePath(),
              "--useExtendedRecordId=true"
            });
    ALAUUIDMintingPipeline.run(uuidOptions);

    // check validation - should be true as UUIDs are validated and generated
    assertTrue(ValidationUtils.checkValidationFile(uuidOptions).getValid());

    ALAInterpretationPipelineOptions sensitivityOptions =
        PipelinesOptionsFactory.create(
            ALAInterpretationPipelineOptions.class,
            new String[] {
              "--datasetId=" + datasetID,
              "--attempt=1",
              "--runner=SparkRunner",
              "--metaFileName=" + ValidationUtils.SENSITIVE_METRICS,
              "--targetPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
              "--inputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
              "--properties=" + itUtils.getPropertiesFilePath(),
              "--useExtendedRecordId=true"
            });
    ALAInterpretedToSensitivePipeline.run(sensitivityOptions);

    String esSchemaPath =
        new File("src/test/resources/complete-event-pipeline/es-event-core-schema.json")
            .getAbsolutePath();

    // run event to ES pipeline
    ALAEventToEsIndexPipeline.main(
        new String[] {
          "--datasetId=" + datasetID,
          "--attempt=1",
          "--runner=SparkRunner",
          "--targetPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
          "--inputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
          "--esSchemaPath=" + esSchemaPath,
          "--esAlias=" + INDEX_NAME,
          "--esIndexName=" + INDEX_NAME + "_" + datasetID,
          "--config=" + itUtils.getPropertiesFilePath()
        });

    // index
    IndexingPipelineOptions solrOptions =
            PipelinesOptionsFactory.create(
                    IndexingPipelineOptions.class,
                    new String[] {
                            "--datasetId=" + datasetID,
                            "--attempt=1",
                            "--runner=SparkRunner",
                            "--metaFileName=" + ValidationUtils.INDEXING_METRICS,
                            "--targetPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
                            "--inputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
                            "--allDatasetsInputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird/all-datasets",
                            "--properties=" + itUtils.getPropertiesFilePath(),
                            "--includeSensitiveDataChecks=true",
                            "--includeImages=false"
                    });

    // check ready for index - should be true as includeSampling=true and sampling now generated
    assertTrue(ValidationUtils.checkReadyForIndexing(solrOptions).getValid());

    IndexRecordPipeline.run(solrOptions);

    // export lat lngs
    SamplingPipelineOptions samplingOptions =
            PipelinesOptionsFactory.create(
                    SamplingPipelineOptions.class,
                    new String[] {
                            "--datasetId=" + datasetID,
                            "--attempt=1",
                            "--runner=DirectRunner",
                            "--targetPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
                            "--inputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
                            "--allDatasetsInputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird/all-datasets",
                            "--properties=" + itUtils.getPropertiesFilePath()
                    });
    SamplingPipeline.run(samplingOptions);

    // sample
    LayerCrawler lc = new LayerCrawler();
    lc.run(samplingOptions);

    // solr
    SolrPipelineOptions solrOptions2 =
            PipelinesOptionsFactory.create(
                    SolrPipelineOptions.class,
                    new String[] {
                            "--datasetId=" + datasetID,
                            "--attempt=1",
                            "--runner=SparkRunner",
                            "--metaFileName=" + ValidationUtils.INDEXING_METRICS,
                            "--targetPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
                            "--inputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird",
                            "--allDatasetsInputPath=/tmp/la-pipelines-test/complete-event-pipeline-ebird/all-datasets",
                            "--properties=" + itUtils.getPropertiesFilePath(),
                            "--zkHost=" + String.join(",", SolrUtils.getZkHosts()),
                            "--solrCollection=" + INDEX_NAME,
                            "--includeSampling=true",
                            "--includeSensitiveDataChecks=true",
                            "--includeImages=false",
                            "--numOfPartitions=10"
                    });
    IndexRecordToSolrPipeline.run(solrOptions2);
  }
}
