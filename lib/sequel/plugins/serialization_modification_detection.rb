# frozen-string-literal: true

module Sequel
  module Plugins
    # This plugin extends the serialization plugin and enables it to detect
    # changes in serialized values by checking whether the current
    # deserialized value is the same as the original deserialized value.
    # The serialization plugin does not do such checks by default, as they
    # often aren't needed and can hurt performance.
    #
    # Note that for this plugin to work correctly, the values you are
    # serializing must roundtrip correctly (i.e. deserialize(serialize(value))
    # should equal value).  This is true in most cases, but not in all.  For
    # example, ruby symbols round trip through yaml, but not json (as they get
    # turned into strings in json).
    #
    # == Example
    #
    #   require 'sequel'
    #   require 'json'
    #   class User < Sequel::Model
    #     plugin :serialization, :json, :permissions
    #     plugin :serialization_modification_detection
    #   end
    #   user = User.create(permissions: {})
    #   user.permissions[:global] = 'read-only'
    #   user.save_changes
    module SerializationModificationDetection
      # Load the serialization plugin automatically.
      def self.apply(model)
        model.plugin :serialization
      end

      module ClassMethods
        Plugins.model_instance_variables(self, :@original_deserialized_values)
      end
      
      module InstanceMethods
        # Compare with the saved data, not the mutable objects returned by the accessors.
        def after_save
          super
          @original_deserialized_values = nil
          if @deserialized_values
            @deserialized_values.each do |column, value|
              # A refresh after inserting may omit a serialized column.  In that
              # case we cannot reconstruct the saved value lazily from @values.
              unless @values.has_key?(column)
                (@original_deserialized_values ||= {})[column] = deserialize_value(column, serialize_value(column, value))
              end
            end
          end
        end

        # Detect which serialized columns have changed.
        def changed_columns
          cc = super
          cc = cc.dup if frozen?
          deserialized_values.each{|c, v| cc << c if !cc.include?(c) && original_deserialized_value(c) != v} 
          cc
        end

        # Freeze the original deserialized values when freezing the instance.
        def freeze
          @original_deserialized_values ||= {}
          super
          @original_deserialized_values.freeze
          self
        end

        private

        # The cached originals belong to the values being replaced.
        def _refresh_set_values(hash)
          @original_deserialized_values = nil
          super
        end

        # Duplicate the original deserialized values when duplicating instance.
        def initialize_copy(other)
          super
          if o = other.instance_variable_get(:@original_deserialized_values)
            @original_deserialized_values = Hash[o]
          end
          self
        end

        # For new objects, serialize any existing deserialized values so that changes can
        # be detected.
        def initialize_set(values)
          super
          serialize_deserialized_values
        end

        # Return the original deserialized value of the column, caching it to improve performance.
        def original_deserialized_value(column)
          originals = @original_deserialized_values ||= {}
          originals.fetch(column) do
            value = deserialize_value(column, self[column])
            originals[column] = value unless frozen?
            value
          end
        end
      end
    end
  end
end
