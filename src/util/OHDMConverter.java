package util;


import inter2ohdm.OHDMImporter;
import java.io.IOException;
import java.io.PrintStream;
import java.sql.SQLException;
import java.util.HashMap;

import inter2ohdm.OHDMUpdateInter;
import inter2ohdm.OSMChunkExtractor;
import inter2ohdm.OSMChunkExtractorCommandBuilder;
import ohdm2osm.OHDMRendering2MapnikTables;
import ohdm2osm.OSMFileExporter;
import ohdm2geoserverrendering.OHDM2Geoserverrendering;
import ohdm2rendering.OHDM2Rendering;
import osm2inter.OSMImport;
import rendering2rdf.Rendering2rdf;
import rendering2strdf.Rendering2stRDF;
import shp2ohdm.Shapefile2OHDM;

/**
 *
 * @author thsc
 */
public class OHDMConverter {
    public static final String CHUNK_FACTORY = "-buildimportcmd";
    public static final String CHUNK_PROCESS = "-chunkprocess";

    public static final String JARNAME = "OHDMConverter.jar"; // TODO: replace this literal with a variable from commandline


    public static void main(String[] args) throws IOException, SQLException {

        if(args.length < 4) {
            /* at least two parameter are required which are 
            defined with at least four arguments
            */
            OHDMConverter.printUsageAndExit("at least two parameters are required");
        }

        String rdfFileString = null;
        String osmFile = null;
        String stRDFFileString = null;
        String importInterDBConfig = null;
        String updateInterDBConfig = null;
        String ohdmDBConfig = null;
        String renderingDBConfig = null;
        String geoserverRenderingDBConfig = null;
        String mapnikDBConfig = null;
        String polygonString = null;
        String dateString = null;
        String historicImportDBConfig = null;

        boolean chunkCmdBuilder = false;
        boolean chunkProcess = false;

        // now get real parameters
        HashMap<String, String> argumentMap = Util.parametersToMap(args,
                false, "[usage description should be added here :/]");

        if(argumentMap != null) {
            // got some - overwrite defaults
            String value = argumentMap.get("-o");
            if (value != null) {  osmFile = value; }

            value = argumentMap.get("-s");
            if (value != null) { stRDFFileString = value; }

            value = argumentMap.get("-f");
            if (value != null) { rdfFileString = value; }

            value = argumentMap.get("-i");
            if (value != null) { importInterDBConfig = value; }

            value = argumentMap.get("-u");
            if (value != null) { updateInterDBConfig = value; }

            value = argumentMap.get("-d");
            if (value != null) { ohdmDBConfig = value; }

            value = argumentMap.get("-r");
            if (value != null) { renderingDBConfig = value; }

            value = argumentMap.get("-g");
            if (value != null) { geoserverRenderingDBConfig = value; }

            value = argumentMap.get("-m");
            if (value != null) { mapnikDBConfig = value; }

            value = argumentMap.get("-p");
            if (value != null) { polygonString = value; }

            value = argumentMap.get("-t");
            if (value != null) { dateString = value; }

            value = argumentMap.get("-h");
            if (value != null) { historicImportDBConfig = value; }

            chunkCmdBuilder = argumentMap.containsKey(CHUNK_FACTORY);
            chunkProcess = argumentMap.containsKey(CHUNK_PROCESS);
        }

        // launch chunk factory
        if(chunkCmdBuilder) {
            OSMChunkExtractorCommandBuilder.main(args);
            System.exit(1);
        }

        // launch chunk process
        if(chunkProcess) {
            OSMChunkExtractor.main(args);
            System.exit(1);
        }

        // check consistency

        // decide to import or to exit
        if(updateInterDBConfig != null && (importInterDBConfig == null || osmFile == null)) {
            OHDMConverter.printUsageAndExit("update requires osm file and intermediate database");
        }

        // unclear what to do: import / update into intermediate db or import / update ohdm from intermediate db
        if( (importInterDBConfig != null || updateInterDBConfig != null) && osmFile == null && ohdmDBConfig == null)  {
            OHDMConverter.printUsageAndExit("unclear what to do: import / update into intermediate db or import / update ohdm from intermediate db");
        }
        
        // unclear what to do: import into ohdm or create rendering database out of ohdm
        if( ohdmDBConfig != null
                && importInterDBConfig == null && updateInterDBConfig == null && renderingDBConfig == null
                && geoserverRenderingDBConfig == null && historicImportDBConfig == null)  {
            OHDMConverter.printUsageAndExit("unclear what to do: ohdm db defined but no import (-i) nor output (-[r|g|m|u|h]");
        }
        
        // debug
        System.out.println("osmFile: " + osmFile);
        System.out.println("stRDF file: " + stRDFFileString);
        System.out.println("RDF file: " + rdfFileString);
        System.out.println("importInterDBConfig: " + importInterDBConfig);
        System.out.println("updateInterDBConfig: " + updateInterDBConfig);
        System.out.println("ohdmDBConfig: " + ohdmDBConfig);
        System.out.println("renderingDBConfig: " + renderingDBConfig);
        System.out.println("geoserverRenderingDBConfig: " + geoserverRenderingDBConfig);
        System.out.println("historicImportDBConfig: " + historicImportDBConfig);
        System.out.println("mapnikDBConfig: " + mapnikDBConfig);
        System.out.println("polygon: " + polygonString);
        System.out.println("date: " + dateString);

        OHDMConverter.printMessage("start processes:");
        if(importInterDBConfig != null && osmFile != null && updateInterDBConfig == null) {
            OHDMConverter.printMessage("import from osm file into intermediate db");
        }
        
        if(updateInterDBConfig != null && importInterDBConfig != null && osmFile != null) {
            OHDMConverter.printMessage("update intermediate db from osm file");
        }

        if(importInterDBConfig != null && ohdmDBConfig != null && updateInterDBConfig == null) {
            OHDMConverter.printMessage("import from intermediate db into ohdm db");
        }
        
        if(updateInterDBConfig != null && (importInterDBConfig != null && ohdmDBConfig != null)) {
            OHDMConverter.printMessage("update ohdm db from intermediate db");
        }
        
        if(renderingDBConfig != null && ohdmDBConfig != null) {
            OHDMConverter.printMessage("produce rendering db");
        }

        if(renderingDBConfig != null && rdfFileString != null) {
            OHDMConverter.printMessage("produce RDF/Turtle");
        }

        // One import from OSM-File to IntermediateDB -- no update
        if(osmFile != null && importInterDBConfig != null && updateInterDBConfig == null) {
            OSMImport.main(new String[]{osmFile, importInterDBConfig});
        }

        // One import from IntermediateDB to OHDM-DB -- no update
        if(importInterDBConfig != null && ohdmDBConfig != null && updateInterDBConfig == null) {
            OHDMImporter.main(new String[]{importInterDBConfig, ohdmDBConfig});
        }

        // Incremental update process from UpdateDB to IntermediateDB and then from IntermediateDB to OHDM-DB
        if(updateInterDBConfig != null && importInterDBConfig != null && ohdmDBConfig != null && osmFile != null && dateString != null) {
            //the meaning of dateString here is the date, when the osmFile was exported

            // make an import to temporary intermediate data base ('UpdateDB')
            OHDMConverter.printMessage("import new osm data into update db");
            OSMImport.main(new String[]{osmFile, updateInterDBConfig});

            // merge temporary ('UpdateDB') and permanent intermediate data base
            // update OHDM-DB from permanent intermediate data base
            OHDMConverter.printMessage("merge update db to intermediate and then to ohdm");
            OHDMUpdateInter.main(new String[]{importInterDBConfig, updateInterDBConfig, ohdmDBConfig, dateString});
        }

        // Could be one invocation of OHDMUpdateInter.main too many -- the prior 'if' already adds changes to OHDM
        /*if(updateInterDBConfig != null && importInterDBConfig != null && ohdmDBConfig != null) {
            // merge changes into ohdm database
            OHDMConverter.printMessage("update ohdm with new osm data");
            OHDMUpdateInter.main(new String[]{importInterDBConfig, ohdmDBConfig});
        }*/

        if(ohdmDBConfig != null &&  renderingDBConfig != null) {
            OHDM2Rendering.main(new String[]{ohdmDBConfig, renderingDBConfig});
        }

        if(ohdmDBConfig != null &&  geoserverRenderingDBConfig != null) {
            OHDM2Geoserverrendering.main(new String[]{ohdmDBConfig, geoserverRenderingDBConfig});
        }

        if(renderingDBConfig != null &&  mapnikDBConfig != null) {
            OHDMRendering2MapnikTables.main(new String[]{renderingDBConfig, mapnikDBConfig});
        }

        if(renderingDBConfig != null &&  osmFile != null && polygonString != null && dateString != null) {
            OSMFileExporter.main(new String[]{renderingDBConfig, dateString, polygonString, osmFile});
        }

        if(renderingDBConfig != null &&  stRDFFileString != null && polygonString != null) {
            Rendering2stRDF.main(new String[]{renderingDBConfig, stRDFFileString, polygonString});
        }

        if(renderingDBConfig != null &&  rdfFileString != null) {
            Rendering2rdf.main(new String[]{renderingDBConfig, rdfFileString});
        }

        if(historicImportDBConfig != null &&  ohdmDBConfig != null) {
            Shapefile2OHDM.main(new String[]{historicImportDBConfig, ohdmDBConfig});
        }
    }

    private static void printUsageAndExit(String message) {
        OHDMConverter.printUsageAndExit(message, System.err);
    }
    
    private static void printMessage(String message) {
        OHDMConverter.printMessage(message, System.err);
    }
    
    private static void printMessage(String message, PrintStream out) {
        out.println(message);
    }
    
    private static void printUsageAndExit(String message, PrintStream out) {
        out.println("Failure:");
        out.println(message);
        out.println("\nUsage:");
        OHDMConverter.printUsageAndExit(out);
    }
    
    private static void printUsageAndExit() {
        OHDMConverter.printUsageAndExit(System.out);
    }
    
    private static void printUsageAndExit(PrintStream out) {
        out.println("-o [osm file (input or output]");
        out.println("-s [stRDF output file]");
        out.println("-f [RDF output file]");
        out.println("-i [parameter file intermediateDB import]");
        out.println("-u [parameter file intermediateDB update]");
        out.println("-d [parameter file OHDM DB]");
        out.println("-r [parameter file rendering DB]");
        out.println("-g [parameter file Geoserver rendering DB]");
        out.println("-m [parameter file mapnik DB]");
        out.println("-h [parameter file import historic geometries]");
        out.println("-p [WKT polygon (EPSG 4326) for osm extraction]");
        out.println("-t [date like 2117-12-11]");
        out.print("\n");
        out.println(CHUNK_FACTORY + " -parallel [#processes] -classpath [further libs] -size [steps] [usual parameters] .. creates command list for parallel processing of huge data sets");
        out.println("see https://github.com/OpenHistoricalDataMap/OSMImportUpdate/wiki for details");
        System.exit(0);
    }
}
