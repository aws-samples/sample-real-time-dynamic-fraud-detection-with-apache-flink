package com.example.fsi.serialization;

import com.example.fsi.model.Transaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.Serializable;

/**
 * Deserializes JSON transaction data from Kafka into Transaction objects
 */
public class TransactionDeserializationSchema implements DeserializationSchema<Transaction>, Serializable {
    
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(TransactionDeserializationSchema.class);
    private transient ObjectMapper objectMapper;
    
    public TransactionDeserializationSchema() {
        initializeObjectMapper();
    }
    
    private void initializeObjectMapper() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        
        // Configure Jackson to handle empty strings for enums
        this.objectMapper.configure(DeserializationFeature.ACCEPT_EMPTY_STRING_AS_NULL_OBJECT, true);
        this.objectMapper.configure(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL, true);
        this.objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        
        // Allow case insensitive enum matching
        this.objectMapper.configure(MapperFeature.ACCEPT_CASE_INSENSITIVE_ENUMS, true);
    }
    
    @Override
    public Transaction deserialize(byte[] message) throws IOException {
        if (objectMapper == null) {
            initializeObjectMapper();
        }
        try {
            return objectMapper.readValue(message, Transaction.class);
        } catch (Exception e) {
            LOG.error("Failed to deserialize transaction: {}", new String(message), e);
            return null; // Return null for invalid messages
        }
    }
    
    @Override
    public boolean isEndOfStream(Transaction nextElement) {
        return false;
    }
    
    @Override
    public TypeInformation<Transaction> getProducedType() {
        return TypeInformation.of(Transaction.class);
    }
} 