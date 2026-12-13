package fr.insee.vtl.prov.utils;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/** Loads {@code trevas.properties} / {@code trevas-dev.properties} for provenance configuration. */
public class PropertiesLoader {

  public static Properties loadProperties() throws IOException {
    Properties configuration = new Properties();
    try (InputStream inputStream =
        PropertiesLoader.class.getClassLoader().getResourceAsStream("trevas.properties")) {
      if (inputStream != null) {
        configuration.load(inputStream);
      }
    }
    try (InputStream inputStreamDev =
        PropertiesLoader.class.getClassLoader().getResourceAsStream("trevas-dev.properties")) {
      if (inputStreamDev != null) {
        configuration.load(inputStreamDev);
      }
    }
    return configuration;
  }
}
