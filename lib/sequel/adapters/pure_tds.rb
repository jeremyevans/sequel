# frozen-string-literal: true

require 'pure_tds'
require_relative 'shared/mssql'

module Sequel
  module PureTds
    class Database < Sequel::Database
      include Sequel::MSSQL::DatabaseMethods
      set_adapter_scheme :puretds
      set_adapter_scheme :pure_tds

      def connect(server)
        opts = server_opts(server)
        opts[:username] = opts[:user]

        case opts[:encrypt]
        when 'optional', 'required', 'strict'
          opts[:encrypt] = opts[:encrypt].to_sym
        when /\A(true|t|1|yes|y)\z/i
          opts[:encrypt] = true
        when /\A(false|f|0|no|n)\z/i
          opts[:encrypt] = false
        end

        [:azure, :read_only_intent, :trust_server_certificate, :verify_certificate].each do |key|
          opts[key] = typecast_value_boolean(opts[key]) if opts.has_key?(key) && !opts[key].nil?
        end

        client = ::PureTds::Client.new(opts)
        client.query_options[:cache_rows] = false

        if typecast_value_boolean(opts[:ansi])
          sql = %w(
            ANSI_NULLS
            ANSI_PADDING
            ANSI_WARNINGS
            ANSI_NULL_DFLT_ON
            QUOTED_IDENTIFIER
            CONCAT_NULL_YIELDS_NULL
          ).map{|setting| "SET #{setting} ON"}.join(";")
          log_connection_yield(sql, client){client.execute(sql).do}
        end

        if (textsize = opts[:textsize])
          sql = "SET TEXTSIZE #{typecast_value_integer(textsize)}"
          log_connection_yield(sql, client){client.execute(sql).do}
        end

        client
      end

      def execute(sql, opts=OPTS)
        synchronize(opts[:server]) do |client|
          begin
            return_method = opts[:return]
            has_block = defined?(yield)
            result = nil
            if (args = opts[:arguments]) && !args.empty?
              types = []
              values = []
              args.each do |key, value|
                literal_value, sql_type = ps_arg_type(value)
                types << "@#{key} #{sql_type}"
                values << "@#{key} = #{literal_value}"
              end
              case return_method
              when :do
                sql = "#{sql}; SELECT @@ROWCOUNT AS AffectedRows"
                single_value = true
              when :insert
                sql = "#{sql}; SELECT CAST(SCOPE_IDENTITY() AS bigint) AS Ident"
                single_value = true
              end
              sql = "EXEC sp_executesql N'#{client.escape(sql)}', N'#{client.escape(types.join(', '))}', #{values.join(', ')}"
              log_connection_yield(sql, client) do
                result = client.execute(sql)
                if single_value
                  has_value = false
                  first_value = nil
                  result.each(:as=>:array) do |row|
                    unless has_value
                      first_value = row[0]
                      has_value = true
                    end
                  end
                  return first_value if has_value
                elsif !has_block
                  # PureTds::Client#execute streams lazily; drain before ensure cancels.
                  result.do
                  return nil
                end
              end
            else
              log_connection_yield(sql, client) do
                result = client.execute(sql)
                return result.public_send(return_method) if return_method
                unless has_block
                  # PureTds::Client#execute streams lazily; drain before ensure cancels.
                  result.do
                  return nil
                end
              end
            end
            yield(result) if has_block
          rescue ::PureTds::Error => error
            raise_error(error, :disconnect=>!client.active?)
          ensure
            result.cancel if result && client.sqlsent? && client.active?
          end
        end
      end

      def execute_dui(sql, opts=OPTS)
        opts = Hash[opts]
        opts[:return] = :do
        execute(sql, opts)
      end

      def execute_insert(sql, opts=OPTS)
        opts = Hash[opts]
        opts[:return] = :insert
        execute(sql, opts)
      end

      def execute_ddl(sql, opts=OPTS)
        opts = Hash[opts]
        opts[:return] = :each
        execute(sql, opts)
        nil
      end

      private

      def adapter_initialize
        set_mssql_unicode_strings
      end

      def column_list_sql(generator)
        primary_keys = []
        generator.constraints.each{|constraint| primary_keys = constraint[:columns] if constraint[:type] == :primary_key}
        generator.columns.each do |column|
          if !primary_keys.include?(column[:name]) && !column[:primary_key] && !column.has_key?(:null) && !column.has_key?(:allow_null)
            column[:null] = true
          end
        end
        super
      end

      def database_error_classes
        [::PureTds::Error]
      end

      def database_specific_error_class(exception, opts)
        case exception.db_error_number
        when 515
          NotNullConstraintViolation
        when 2627
          UniqueConstraintViolation
        else
          super
        end
      end

      def dataset_class_default
        Dataset
      end

      def disconnect_error?(exception, opts)
        super ||
          (opts[:conn] && !opts[:conn].active?) ||
          exception.is_a?(::PureTds::ConnectionError) ||
          exception.is_a?(::PureTds::TimeoutError) ||
          (exception.is_a?(::PureTds::Error) &&
            /\A(Attempt to initiate a new Adaptive Server operation with results pending|The request failed to run because the batch is aborted, this can be caused by abort signal sent from client|Adaptive Server connection timed out|DBPROCESS is dead or not enabled)/.match(exception.message))
      end

      def log_connection_execute(conn, sql)
        log_connection_yield(sql, conn){conn.execute(sql).each}
      end

      def ps_arg_type(value)
        case value
        when Integer
          [value, 'bigint']
        when Float
          [value, 'double precision']
        when Numeric
          [value, 'numeric']
        when Time
          if value.is_a?(SQLTime)
            [literal(value), 'time']
          else
            [literal(value), 'datetime']
          end
        when DateTime
          [literal(value), 'datetime']
        when Date
          [literal(value), 'date']
        when nil
          ['NULL', 'nvarchar(max)']
        when true
          ['1', 'int']
        when false
          ['0', 'int']
        when SQL::Blob
          [literal(value), 'varbinary(max)']
        else
          [literal(value), 'nvarchar(max)']
        end
      end
    end

    class Dataset < Sequel::Dataset
      include Sequel::MSSQL::DatasetMethods

      module ArgumentMapper
        include Sequel::Dataset::ArgumentMapper

        protected

        def map_to_prepared_args(hash)
          args = {}
          hash.each{|key, value| args[key.to_s.gsub('.', '__')] = value}
          args
        end

        private

        def prepared_arg(key)
          LiteralString.new("@#{key.to_s.gsub('.', '__')}".freeze)
        end
      end

      PreparedStatementMethods = prepared_statements_module(
        "sql = prepared_sql; opts = Hash[opts]; opts[:arguments] = bind_arguments",
        ArgumentMapper
      )

      def fetch_rows(sql)
        execute(sql) do |result|
          columns = result.fields.map{|column| output_identifier(column)}
          each_options = db.timezone == :utc ? {:as=>:array, :timezone=>:utc} : {:as=>:array}
          if columns.empty?
            resolved_columns = nil
            result.each(each_options) do |values|
              unless resolved_columns
                resolved_columns = result.fields.map{|column| output_identifier(column)}
                self.columns = resolved_columns
              end
              row = {}
              resolved_columns.each_with_index{|column, index| row[column] = values[index]}
              yield row
            end
          else
            self.columns = columns
            result.each(each_options) do |values|
              row = {}
              columns.each_with_index{|column, index| row[column] = values[index]}
              yield row
            end
          end
        end
        self
      end

      private

      def literal_string_append(sql, value)
        sql << (mssql_unicode_strings ? "N'" : "'")
        sql << db.synchronize(@opts[:server]){|client| client.escape(value)}.gsub(/\\((?:\r\n)|\n)/, '\\\\\\\\\\1\\1') << "'"
      end

      def prepared_statement_modules
        [PreparedStatementMethods]
      end
    end
  end
end
